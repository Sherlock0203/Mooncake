#pragma once

#include <algorithm>
#include <cstddef>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <asio/post.hpp>
#include <asio/thread_pool.hpp>
#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/type_traits.h>
#include <ylt/util/utils.hpp>

#include "ha/submaster_watchdog.h"

namespace mooncake {

namespace rpc_worker_pool_detail {

// ylt reports the parameters of a function that takes none as void.
template <auto Method>
using HandlerParams = std::conditional_t<
    std::is_void_v<::util::function_parameters_t<decltype(Method)>>,
    std::tuple<>, ::util::function_parameters_t<decltype(Method)>>;

// A coroutine handler that runs Method on the pool's worker threads. Its
// parameters are the decayed parameters of Method, which is what coro_rpc
// deserializes the request into, so the coroutine frame owns them.
template <auto Method, typename Service,
          typename Params = HandlerParams<Method>>
class PooledHandler;

template <auto Method, typename Service, typename... Params>
class PooledHandler<Method, Service, std::tuple<Params...>> {
    using Result = ::util::function_return_type_t<decltype(Method)>;

   public:
    PooledHandler(Service& service, asio::thread_pool::executor_type executor,
                  std::shared_ptr<watchdog::WorkProgress> progress)
        : service_(service), executor_(executor), progress_(std::move(progress)) {}

    async_simple::coro::Lazy<Result> Handle(Params... params) {
        auto result = co_await coro_io::post(
            [&]() -> Result {
                struct Work {
                    watchdog::WorkProgress* progress;
                    ~Work() {
                        if (progress) {
                            ++progress->completed;
                            --progress->running;
                        }
                    }
                } work{progress_.get()};
                if (work.progress) ++work.progress->running;
                return (service_.*Method)(std::move(params)...);
            },
            executor_);
        co_return std::move(result).value();
    }

   private:
    Service& service_;
    asio::thread_pool::executor_type executor_;
    std::shared_ptr<watchdog::WorkProgress> progress_;
};

}  // namespace rpc_worker_pool_detail

// Runs RPC handlers on worker threads, apart from the server's io threads.
// coro_rpc binds every connection to one io thread and runs a plain handler
// inline on it, so a slow handler stops that thread from reading any other
// connection bound to it -- the Ping of a healthy client included. A handler
// registered here only queues the call on a worker thread, and the io thread
// goes back to reading.
class RpcWorkerPool {
   public:
    // asio starts no threads for a count of 0, which would leave every
    // pooled call queued forever, so at least one worker is started.
    explicit RpcWorkerPool(size_t thread_count, bool track_progress = false)
        : threads_(std::max<size_t>(thread_count, 1)),
          progress_(track_progress ? std::make_shared<watchdog::WorkProgress>()
                                   : nullptr) {}

    void PublishWatchdogProbe() {
        if (!progress_) return;
        watchdog::HealthSocket::SetBusinessProbe(
            [executor = threads_.get_executor(), progress = progress_] {
                asio::post(executor, [progress] {
                    ++progress->probe;
                    progress->probe_pending.store(false);
                });
            },
            progress_);
    }
    // Waits for the calls already queued. Destroy it after the server has
    // stopped and before the service the handlers call into.
    ~RpcWorkerPool() {
        if (progress_) watchdog::HealthSocket::SetBusinessProbe({});
        threads_.join();
    }

    RpcWorkerPool(const RpcWorkerPool&) = delete;
    RpcWorkerPool& operator=(const RpcWorkerPool&) = delete;

    // Registers Method under the route key coro_rpc derives from its name,
    // so clients call it exactly as before.
    template <auto Method, typename Service>
    void Register(coro_rpc::coro_rpc_server& server, Service& service) {
        using Handler = rpc_worker_pool_detail::PooledHandler<Method, Service>;
        auto handler =
            std::make_shared<Handler>(service, threads_.get_executor(), progress_);
        server.register_handler<&Handler::Handle>(handler.get(),
                                                  coro_rpc::func_id<Method>());
        handlers_.push_back(std::move(handler));
    }

   private:
    asio::thread_pool threads_;
    std::shared_ptr<watchdog::WorkProgress> progress_;
    std::vector<std::shared_ptr<void>> handlers_;
};

}  // namespace mooncake

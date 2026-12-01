/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "cluster/http_client.h"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <cstring>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace mooncake {
namespace st {
namespace {
constexpr const char *kHost = "127.0.0.1";

enum class ParseState { kIncomplete, kComplete, kMalformed };

std::string ToLower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return s;
}

std::string Trim(const std::string &s) {
    const auto begin = s.find_first_not_of(" \t");
    if (begin == std::string::npos) {
        return "";
    }
    const auto end = s.find_last_not_of(" \t");
    return s.substr(begin, end - begin + 1);
}

bool Connect(uint16_t port, int timeoutMs, int &fd) {
    fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, kHost, &addr.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
        if (errno != EINPROGRESS) {
            close(fd);
            return false;
        }
        pollfd pfd{fd, POLLOUT, 0};
        if (poll(&pfd, 1, timeoutMs) <= 0) {
            close(fd);
            return false;
        }
        int err = 0;
        socklen_t len = sizeof(err);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) {
            close(fd);
            return false;
        }
    }
    // Blocking I/O guarded by kernel timeouts keeps the read loop simple.
    const int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
    timeval tv{};
    tv.tv_sec = timeoutMs / 1000;
    tv.tv_usec = (timeoutMs % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    return true;
}

bool SendAll(int fd, const std::string &data) {
    size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n =
            send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        sent += static_cast<size_t>(n);
    }
    return true;
}

// Decodes a chunked body; std::nullopt while the terminating chunk is missing.
std::optional<std::string> DecodeChunked(const std::string &data) {
    std::string body;
    size_t pos = 0;
    while (true) {
        const auto eol = data.find("\r\n", pos);
        if (eol == std::string::npos) {
            return std::nullopt;
        }
        const size_t size =
            std::strtoul(data.substr(pos, eol - pos).c_str(), nullptr, 16);
        pos = eol + 2;
        if (size == 0) {
            return body;
        }
        if (pos + size + 2 > data.size()) {
            return std::nullopt;
        }
        body.append(data, pos, size);
        pos += size + 2;
    }
}

// `closed` tells whether the peer already closed the connection, which is the
// only end-of-body signal when the response carries no length information.
ParseState TryParse(const std::string &raw, bool closed, HttpResponse &resp) {
    const auto headerEnd = raw.find("\r\n\r\n");
    if (headerEnd == std::string::npos) {
        return ParseState::kIncomplete;
    }
    const std::string head = raw.substr(0, headerEnd);
    const std::string rest = raw.substr(headerEnd + 4);

    const auto lineEnd = head.find("\r\n");
    const std::string statusLine = head.substr(0, lineEnd);
    const auto sp1 = statusLine.find(' ');
    const auto sp2 = statusLine.find(' ', sp1 + 1);
    if (sp1 == std::string::npos || sp2 == std::string::npos) {
        resp.error = "malformed status line: " + statusLine;
        return ParseState::kMalformed;
    }
    resp.status = std::atoi(statusLine.substr(sp1 + 1, sp2 - sp1 - 1).c_str());

    size_t pos = lineEnd + 2;
    while (pos < head.size()) {
        auto next = head.find("\r\n", pos);
        if (next == std::string::npos) {
            next = head.size();
        }
        const std::string line = head.substr(pos, next - pos);
        pos = next + 2;
        const auto colon = line.find(':');
        if (colon == std::string::npos) {
            continue;
        }
        resp.headers.emplace(ToLower(Trim(line.substr(0, colon))),
                             Trim(line.substr(colon + 1)));
    }

    const auto encoding = resp.Header("transfer-encoding");
    if (encoding && ToLower(*encoding).find("chunked") != std::string::npos) {
        auto body = DecodeChunked(rest);
        if (!body) {
            return ParseState::kIncomplete;
        }
        resp.body = std::move(*body);
        return ParseState::kComplete;
    }
    if (const auto length = resp.Header("content-length")) {
        const size_t want = std::strtoul(length->c_str(), nullptr, 10);
        if (rest.size() < want) {
            return ParseState::kIncomplete;
        }
        resp.body = rest.substr(0, want);
        return ParseState::kComplete;
    }
    // No length information: the body ends when the peer closes the connection.
    resp.body = rest;
    return closed ? ParseState::kComplete : ParseState::kIncomplete;
}

HttpResponse DoRequest(uint16_t port, const std::string &request,
                       int timeoutMs) {
    HttpResponse resp;
    int fd = -1;
    if (!Connect(port, timeoutMs, fd)) {
        resp.error = "cannot connect to 127.0.0.1:" + std::to_string(port);
        return resp;
    }
    if (!SendAll(fd, request)) {
        close(fd);
        resp.error = "send failed: " + std::string(std::strerror(errno));
        return resp;
    }
    std::string raw;
    char buf[8192];
    bool closed = false;
    while (true) {
        resp = HttpResponse();
        const ParseState state = TryParse(raw, closed, resp);
        if (state != ParseState::kIncomplete) {
            break;
        }
        const ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n > 0) {
            raw.append(buf, static_cast<size_t>(n));
        } else if (n == 0) {
            closed = true;
        } else if (errno != EINTR) {
            resp = HttpResponse();
            resp.error = "recv failed: " + std::string(std::strerror(errno));
            break;
        }
    }
    close(fd);
    return resp;
}
}  // namespace

std::optional<std::string> HttpResponse::Header(const std::string &name) const {
    const auto it = headers.find(ToLower(name));
    if (it == headers.end()) {
        return std::nullopt;
    }
    return it->second;
}

HttpResponse HttpGet(uint16_t port, const std::string &path, int timeoutMs) {
    const std::string request = "GET " + path + " HTTP/1.0\r\nHost: " + kHost +
                                "\r\nConnection: close\r\n\r\n";
    return DoRequest(port, request, timeoutMs);
}

HttpResponse HttpPost(uint16_t port, const std::string &path,
                      const std::string &body, int timeoutMs) {
    const std::string request = "POST " + path + " HTTP/1.0\r\nHost: " + kHost +
                                "\r\nConnection: close\r\nContent-Type: "
                                "application/json\r\nContent-Length: " +
                                std::to_string(body.size()) + "\r\n\r\n" + body;
    return DoRequest(port, request, timeoutMs);
}

}  // namespace st
}  // namespace mooncake

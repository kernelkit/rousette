/*
 * Copyright (C) 2025 CESNET, https://photonics.cesnet.cz/
 *
 * Written by Tomáš Pecka <tomas.pecka@cesnet.cz>
 */

#include <chrono>

namespace rousette::restconf::utils {

bool pipeHasData(const int fd);
bool pipeWaitForData(const int fd, const std::chrono::milliseconds timeout);
bool pipeIsClosedAndNoData(const int fd);
}

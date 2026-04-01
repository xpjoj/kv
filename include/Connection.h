#pragma once

#include <cstdint>
#include <vector>

struct Connection {
    std::vector<char> in_buffer;
    std::vector<char> out_buffer;
};


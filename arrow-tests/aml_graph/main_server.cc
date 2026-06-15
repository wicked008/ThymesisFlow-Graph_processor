#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/result.h>
#include <arrow/compute/api.h>
#include <arrow/compute/api.h>

#include <iostream>
#include <vector>
#include <set>
#include <chrono>

#include "tests.h"

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;


int main() {
	arrow::Status st = TestGraphManagerGrpcServer();
  if (!st.ok()) {
    std::cerr << st << std::endl;
    std::cout << "Exiting suddently!\n";
    return 1;
  }
  std::cout << "Exiting gracefully!\n";
  return 0;
}


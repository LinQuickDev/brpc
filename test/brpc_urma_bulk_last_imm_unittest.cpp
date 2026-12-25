// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// The bulk-path tests with --urma_bulk_push_last_imm and pushed requests.
// The mock places WRITEs in posting order, so this checks the protocol, not
// the device's strong ordering. URMA initializes once per process, hence a
// separate binary.
#define URMA_BULK_TEST_LAST_IMM 1
#include "brpc_urma_bulk_unittest.cpp"

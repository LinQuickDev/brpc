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

#ifndef BRPC_URMA_MOCK_URMA_H
#define BRPC_URMA_MOCK_URMA_H

namespace brpc {
namespace urma {

enum class UrmaMockDeviceFailure {
    kNone,
    kEidLookup,
    kContextCreation,
};

// Configures the mock before initialization. A configured device name is
// included in enumeration. urma_uninit clears the configured failures.
bool SetUrmaMockDeviceFailure(const char* device_name,
                              UrmaMockDeviceFailure failure);

}  // namespace urma
}  // namespace brpc

#endif  // BRPC_URMA_MOCK_URMA_H

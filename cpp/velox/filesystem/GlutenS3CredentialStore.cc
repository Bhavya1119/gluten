/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "filesystem/GlutenS3CredentialStore.h"

#include <mutex>

#include <glog/logging.h>

namespace gluten {

namespace {

constexpr std::string_view kSchemeSeparator{"://"};

/// Credentials must never be logged. This yields a short, non-reversible hint
/// that is enough to correlate a request with a credential in the logs.
std::string fingerprint(const std::string& accessKey) {
  if (accessKey.size() <= 4) {
    return "****";
  }
  return "****" + accessKey.substr(accessKey.size() - 4);
}

} // namespace

std::string normalizeS3Prefix(std::string_view pathPrefix) {
  std::string_view remaining = pathPrefix;
  const auto schemePos = remaining.find(kSchemeSeparator);
  if (schemePos != std::string_view::npos) {
    remaining = remaining.substr(schemePos + kSchemeSeparator.size());
  }
  while (!remaining.empty() && remaining.back() == '/') {
    remaining.remove_suffix(1);
  }
  return std::string(remaining);
}

GlutenS3CredentialStore& GlutenS3CredentialStore::get() {
  static GlutenS3CredentialStore instance;
  return instance;
}

void GlutenS3CredentialStore::put(std::string_view pathPrefix, S3Credential credential) {
  auto key = normalizeS3Prefix(pathPrefix);
  if (key.empty()) {
    LOG(WARNING) << "Ignoring S3 credential pushed for an empty path prefix.";
    return;
  }

  credentials_.withWLock([&](auto& credentials) {
    auto it = credentials.find(key);
    if (it == credentials.end()) {
      VLOG(1) << "Installing S3 credential " << fingerprint(credential.accessKey) << " for prefix '" << key << "'.";
      credentials.emplace(std::move(key), std::move(credential));
      return;
    }
    if (it->second.accessKey != credential.accessKey || it->second.sessionToken != credential.sessionToken) {
      VLOG(1) << "Refreshing S3 credential for prefix '" << key << "': " << fingerprint(it->second.accessKey) << " -> "
              << fingerprint(credential.accessKey) << ".";
    }
    it->second = std::move(credential);
  });
}

std::optional<S3Credential> GlutenS3CredentialStore::findForBucket(std::string_view bucket) const {
  const auto key = normalizeS3Prefix(bucket);
  if (key.empty()) {
    return std::nullopt;
  }

  return credentials_.withRLock([&](const auto& credentials) -> std::optional<S3Credential> {
    if (const auto exact = credentials.find(key); exact != credentials.end()) {
      return exact->second;
    }

    // Entries registered for a prefix inside the bucket, e.g. a table location.
    const auto bucketPrefix = key + "/";
    std::optional<S3Credential> found;
    for (const auto& [prefix, credential] : credentials) {
      if (prefix.compare(0, bucketPrefix.size(), bucketPrefix) != 0) {
        continue;
      }
      if (!found.has_value()) {
        found = credential;
        continue;
      }
      if (found->accessKey != credential.accessKey) {
        static std::once_flag warnOnce;
        std::call_once(warnOnce, [&]() {
          LOG(WARNING) << "Bucket '" << key
                       << "' carries more than one vended S3 credential. velox caches a single S3 client per bucket, "
                          "so the first credential wins for native reads. Use "
                          "spark.gluten.velox.s3VendedCredentialsEnabled=false and fall back to vanilla scans if the "
                          "tables need distinct credentials.";
        });
        break;
      }
    }
    return found;
  });
}

std::optional<S3Credential> GlutenS3CredentialStore::findForPath(std::string_view bucketAndKey) const {
  const auto path = normalizeS3Prefix(bucketAndKey);
  if (path.empty()) {
    return std::nullopt;
  }

  return credentials_.withRLock([&](const auto& credentials) -> std::optional<S3Credential> {
    std::optional<S3Credential> found;
    size_t bestLength = 0;
    for (const auto& [prefix, credential] : credentials) {
      const bool matches = path.compare(0, prefix.size(), prefix) == 0 &&
          (path.size() == prefix.size() || path[prefix.size()] == '/');
      if (matches && prefix.size() >= bestLength) {
        bestLength = prefix.size();
        found = credential;
      }
    }
    return found;
  });
}

bool GlutenS3CredentialStore::empty() const {
  return credentials_.withRLock([](const auto& credentials) { return credentials.empty(); });
}

void GlutenS3CredentialStore::testingClear() {
  credentials_.withWLock([](auto& credentials) { credentials.clear(); });
}

} // namespace gluten

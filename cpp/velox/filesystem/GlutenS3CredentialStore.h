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

#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include <folly/Synchronized.h>

namespace gluten {

/// Name Gluten's vended-credentials provider is registered under with velox
/// (GlutenS3FileSystem.cc) and selected by, through
/// 'hive.s3.aws-credentials-provider' (ConfigExtractor.cc).
constexpr const char* kGlutenVendedCredentialsProvider = "gluten-vended";

/// A set of S3 credentials resolved on the JVM side, typically vended by a
/// catalog (Unity Catalog, Iceberg REST, ...) with a short TTL. Unlike
/// velox's static S3Config credentials, this can carry a session token, which
/// STS credentials require.
struct S3Credential {
  std::string accessKey;
  std::string secretKey;
  /// Empty for non-STS (long lived) credentials.
  std::string sessionToken;
  /// Epoch millis. 0 means 'unknown / does not expire'.
  int64_t expiryMillis{0};
};

/// Process-global registry of S3 credentials pushed down from the JVM, keyed by
/// a normalized path prefix ("bucket" or "bucket/some/prefix").
///
/// The JVM resolves credentials per scanned table (see
/// org.apache.gluten.fs.S3VendedCredentialExtractor) and installs them here at
/// task start. GlutenVendedCredentialsProvider reads from the store on every
/// signed S3 request, which is what makes credential renewal visible to an
/// already-cached S3FileSystem / S3Client.
///
/// Thread-safe. Entries are additive; putting the same prefix again replaces the
/// credential, which is how renewal is propagated.
class GlutenS3CredentialStore {
 public:
  static GlutenS3CredentialStore& get();

  /// 'pathPrefix' may be a full URI ("s3://bucket/prefix"), a scheme-less
  /// prefix ("bucket/prefix") or a bare bucket. It is normalized before being
  /// stored.
  void put(std::string_view pathPrefix, S3Credential credential);

  /// Resolves the credential to use for 'bucket'. Prefers an entry registered
  /// for the bucket itself, otherwise takes an entry registered for a prefix
  /// inside that bucket. Returns std::nullopt when nothing was pushed for the
  /// bucket, in which case the caller must fall back to the statically
  /// configured credentials.
  ///
  /// NOTE: velox caches one S3FileSystem (and therefore one S3Client) per
  /// bucket and endpoint, so credential selection on the read path can only be
  /// bucket-granular. When a single bucket carries several distinct vended
  /// credentials, the first one registered wins and a warning is logged once.
  std::optional<S3Credential> findForBucket(std::string_view bucket) const;

  /// Longest-prefix match against 'bucketAndKey' ("bucket/key/path"). Used
  /// where the full object path is known.
  std::optional<S3Credential> findForPath(std::string_view bucketAndKey) const;

  /// True when the JVM has not pushed any credential. Lets callers skip the
  /// store entirely and keep velox's default behavior.
  bool empty() const;

  /// Test-only.
  void testingClear();

 private:
  GlutenS3CredentialStore() = default;

  folly::Synchronized<std::map<std::string, S3Credential>> credentials_;
};

/// Strips the scheme ("s3://", "s3a://", "s3n://") and any trailing '/' so that
/// prefixes pushed from the JVM and buckets coming from velox's S3Config are
/// comparable.
std::string normalizeS3Prefix(std::string_view pathPrefix);

} // namespace gluten

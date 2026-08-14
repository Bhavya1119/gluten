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
package org.apache.gluten.fs;

/**
 * Installs S3 credentials resolved on the JVM side into the native credential store, so native
 * readers and writers use the same credentials Spark itself would use for a given table. Needed for
 * catalog-vended (STS) credentials, whose session token cannot be expressed through velox's static
 * S3 configuration.
 *
 * <p>The native store is process-global, not per {@code Runtime}, because velox caches one S3
 * client per bucket for the whole process. Calls are idempotent, so pushing the same credential
 * again is cheap; pushing a refreshed credential for a prefix replaces the previous one.
 */
public class S3CredentialsJniWrapper {
  private S3CredentialsJniWrapper() {}

  /**
   * @param pathPrefix table location or bucket the credential is valid for, e.g. {@code
   *     s3://bucket/db/table}
   * @param sessionToken empty string for long-lived credentials
   * @param expiryMillis epoch millis, or 0 when unknown
   */
  public static native void updateCredentials(
      String pathPrefix,
      String accessKey,
      String secretKey,
      String sessionToken,
      long expiryMillis);
}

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
package org.apache.gluten.fs

import org.apache.spark.SparkEnv
import org.apache.spark.internal.Logging

import org.apache.hadoop.conf.Configuration

import java.io.Closeable
import java.net.URI
import java.util.Locale

import scala.util.control.NonFatal

/** S3 credentials resolved from a scan's Hadoop configuration. */
case class S3Credentials(
    pathPrefix: String,
    accessKey: String,
    secretKey: String,
    sessionToken: String,
    expiryMillis: Long)

/**
 * Resolves the S3 credentials the JVM would use for a given table location, so they can be handed
 * to the native scan (see [[S3CredentialsJniWrapper]]).
 *
 * Resolution goes through hadoop-aws' credential provider chain rather than reading
 * `fs.s3a.access.key` and friends directly. That is deliberate: catalogs that vend credentials
 * install a *provider class* plus its bootstrap state (Unity Catalog, for instance, sets
 * `fs.s3a.aws.credentials.provider=io.unitycatalog.hadoop.internal.auth.AwsVendedTokenProvider` and
 * `fs.s3a.init.*`), so there is no static key to read, and the provider is what refreshes the
 * credential when it nears expiry.
 *
 * hadoop-aws is reached reflectively: Gluten does not depend on it at compile time, and the entry
 * point differs between Hadoop 3.4 (AWS SDK v2) and 3.3 (SDK v1).
 */
object S3VendedCredentialExtractor extends Logging {

  private val s3Schemes = Set("s3", "s3a", "s3n")

  // Written by Unity Catalog alongside the vended provider; epoch millis.
  private val ucInitCredentialExpiryKey = "fs.s3a.init.credential.expired.time"

  private val sparkHadoopPrefix = "spark.hadoop."

  def isS3Location(location: String): Boolean = {
    try {
      val scheme = new URI(location).getScheme
      scheme != null && s3Schemes.contains(scheme.toLowerCase(Locale.ROOT))
    } catch {
      case NonFatal(_) => false
    }
  }

  /**
   * Resolves credentials for `location` using `scanProps` (the `fs.*` options carried by the scan)
   * layered on top of the session-level Hadoop configuration.
   *
   * Returns None when the location is not on S3, when no scan-level properties were shipped
   * (nothing table-specific to resolve, so velox's static configuration is already correct), or
   * when resolution fails. A None never breaks the query: the native provider falls back to the
   * statically configured credentials.
   */
  def resolve(location: String, scanProps: Map[String, String]): Option[S3Credentials] = {
    if (scanProps.isEmpty || !isS3Location(location)) {
      return None
    }
    try {
      val conf = effectiveHadoopConf(scanProps)
      val uri = new URI(location)
      resolveThroughProviderChain(uri, conf).map {
        case (accessKey, secretKey, sessionToken, expiryFromCredential) =>
          val expiry = if (expiryFromCredential > 0) {
            expiryFromCredential
          } else {
            conf.getLong(ucInitCredentialExpiryKey, 0L)
          }
          S3Credentials(location, accessKey, secretKey, sessionToken, expiry)
      }
    } catch {
      case NonFatal(e) =>
        logWarning(
          s"Failed to resolve S3 credentials for $location. The native scan will fall back to " +
            s"the statically configured credentials, which may not have access to this table.",
          e
        )
        None
    }
  }

  /**
   * Reproduces `SessionState.newHadoopConfWithOptions(relation.options)` on the executor, where
   * there is no SparkSession: session-level `spark.hadoop.*` first, scan-level `fs.*` on top.
   */
  private def effectiveHadoopConf(scanProps: Map[String, String]): Configuration = {
    val conf = new Configuration()
    Option(SparkEnv.get).foreach {
      env =>
        env.conf.getAll.foreach {
          case (key, value) if key.startsWith(sparkHadoopPrefix) =>
            conf.set(key.substring(sparkHadoopPrefix.length), value)
          case _ =>
        }
    }
    scanProps.foreach { case (key, value) => conf.set(key, value) }
    conf
  }

  /** Returns (accessKey, secretKey, sessionToken, expiryMillis). */
  private def resolveThroughProviderChain(
      uri: URI,
      conf: Configuration): Option[(String, String, String, Long)] = {
    resolveWithSdkV2(uri, conf).orElse(resolveWithSdkV1(uri, conf))
  }

  // hadoop-aws >= 3.4: CredentialProviderListFactory -> software.amazon.awssdk credentials.
  private def resolveWithSdkV2(
      uri: URI,
      conf: Configuration): Option[(String, String, String, Long)] = {
    withProviderList(
      "org.apache.hadoop.fs.s3a.auth.CredentialProviderListFactory",
      "createAWSCredentialProviderList",
      uri,
      conf) {
      providers =>
        val credentials = invoke(providers, "resolveCredentials")
        val accessKey = invokeString(credentials, "accessKeyId")
        val secretKey = invokeString(credentials, "secretAccessKey")
        val sessionToken = invokeStringOrEmpty(credentials, "sessionToken")
        val expiry = optionalInstantMillis(credentials, "expirationTime")
        (accessKey, secretKey, sessionToken, expiry)
    }
  }

  // hadoop-aws 3.3.x: S3AUtils -> com.amazonaws credentials.
  private def resolveWithSdkV1(
      uri: URI,
      conf: Configuration): Option[(String, String, String, Long)] = {
    withProviderList(
      "org.apache.hadoop.fs.s3a.S3AUtils",
      "createAWSCredentialProviderSet",
      uri,
      conf) {
      providers =>
        val credentials = invoke(providers, "getCredentials")
        val accessKey = invokeString(credentials, "getAWSAccessKeyId")
        val secretKey = invokeString(credentials, "getAWSSecretKey")
        val sessionToken = invokeStringOrEmpty(credentials, "getSessionToken")
        (accessKey, secretKey, sessionToken, 0L)
    }
  }

  private def withProviderList(
      factoryClassName: String,
      factoryMethodName: String,
      uri: URI,
      conf: Configuration)(
      resolve: AnyRef => (String, String, String, Long)): Option[(String, String, String, Long)] = {
    val providers =
      try {
        // hadoop-aws lives on the user classpath, so resolve against the context
        // classloader rather than Gluten's own.
        // scalastyle:off classforname
        val factory =
          Class.forName(factoryClassName, true, Thread.currentThread().getContextClassLoader)
        // scalastyle:on classforname
        val method = factory.getMethod(factoryMethodName, classOf[URI], classOf[Configuration])
        Option(method.invoke(null, uri, conf))
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException => None
      }

    providers.flatMap {
      list =>
        try {
          val (accessKey, secretKey, sessionToken, expiry) = resolve(list)
          if (isBlank(accessKey) || isBlank(secretKey)) {
            logWarning(s"$factoryClassName resolved empty S3 credentials for $uri.")
            None
          } else {
            Some((accessKey, secretKey, sessionToken, expiry))
          }
        } finally {
          // hadoop-aws' provider list is Closeable and is created per resolution here, mirroring
          // what a fresh S3AFileSystem would do. Vended providers keep their own JVM-level cache,
          // so closing does not force a re-fetch on the next task.
          list match {
            case closeable: Closeable =>
              try closeable.close()
              catch { case NonFatal(_) => }
            case _ =>
          }
        }
    }
  }

  private def invoke(target: AnyRef, methodName: String): AnyRef =
    target.getClass.getMethod(methodName).invoke(target)

  private def invokeString(target: AnyRef, methodName: String): String =
    Option(invoke(target, methodName)).map(_.toString).getOrElse("")

  private def invokeStringOrEmpty(target: AnyRef, methodName: String): String = {
    try {
      invokeString(target, methodName)
    } catch {
      case _: NoSuchMethodException => "" // Not session credentials: no token to carry.
    }
  }

  private def optionalInstantMillis(target: AnyRef, methodName: String): Long = {
    try {
      invoke(target, methodName) match {
        case optional: java.util.Optional[_] if optional.isPresent =>
          optional.get() match {
            case instant: java.time.Instant => instant.toEpochMilli
            case _ => 0L
          }
        case instant: java.time.Instant => instant.toEpochMilli
        case date: java.util.Date => date.getTime
        case _ => 0L
      }
    } catch {
      case _: NoSuchMethodException => 0L
    }
  }

  private def isBlank(value: String): Boolean = value == null || value.trim.isEmpty
}

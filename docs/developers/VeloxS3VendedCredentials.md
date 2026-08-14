# Native S3 scans of Delta tables with catalog-vended credentials (403 Access Denied)

Scope: Velox backend, Spark 4.1 / Scala 2.13 / JDK 17, `delta-spark` 4.x, Unity Catalog
(`io.unitycatalog.spark.UCSingleCatalog`) against a Databricks UC endpoint, data on S3.

Tracking issue: [apache/gluten#12701](https://github.com/apache/gluten/issues/12701) — filed for
Iceberg REST catalogs, but the gap is the same class of bug. This document works it out for the
Delta + Unity Catalog path and proposes a fix that also covers Iceberg, Hudi and plain S3A.

**Verified against** Gluten `main` @ `de3b4c40d`, which pins Velox
`IBM/velox@dft-2026_08_12` (`ep/build-velox/src/get-velox.sh`; `ibm-2026_08_12` when built with
`--enable_enhanced_features=ON`). The `spark-4.1` profile pins Spark 4.1.1, `delta-spark_4.1` 4.1.0
(`delta.binary.version=40` → `gluten-delta/src-delta40`), Iceberg 1.11.0, Hudi 1.2.0.

Two things changed relative to the state described in issue #12701, both re-checked at the exact
pin above:

* `S3Config` still has **no** session-token key, and `S3FileSystem` still ignores
  `FileOptions::tokenProvider` — the root cause is unchanged.
* The token-provider *plumbing* around it is now complete up to the filesystem boundary (§6.1). That
  shrinks the Velox-side work for the per-table variant considerably, and opens a third option that
  needs no Velox patch at all.

---

## 1. What actually fails

The Delta transaction log is read by the JVM and succeeds. The Parquet data files are read by
Velox and fail:

```
Reason: Failed to get S3 object due to: 'Access denied'.
Path:'s3://sd-databricks-prd-workspace-root/user/dp/.../part-00001-....snappy.parquet'
HTTP Status Code:403 ... Operator: TableScan[0]
File: velox/connectors/hive/storage_adapters/s3fs/S3ReadFile.cpp
```

Two different credential sources are in play in the same query:

| Reader | Credentials used | Result |
|---|---|---|
| JVM: `_delta_log` JSON/checkpoint via `S3AFileSystem` | UC-vended, per-table STS triple | works |
| Native: Parquet data files via Velox `S3FileSystem` | process-global `hive.s3.*` → EC2 instance role | 403 |

### 1.1 Where the vended credentials live

`UCSingleCatalog.loadTable` → `UCProxy.loadV1Table` calls
`UCCredentialHadoopConfs.builder(...).buildForTable(tableId, READ_WRITE)` and merges the result
into the table's **storage properties** (`CatalogTable.storage.properties`, plus a duplicate copy
under the `option.` prefix). Delta forwards the `fs.*` subset into the Hadoop configuration it uses
for that table, so the properties reach `HadoopFsRelation.options` — they are **never** in
`SparkConf`.

What UC puts there (see `S3CredPropsBuilder` in the `unitycatalog` connectors/hadoop module):

* renewal enabled (the default, `spark.sql.catalog.<cat>.renewCredentialEnabled` unset):
  * `fs.s3a.aws.credentials.provider = io.unitycatalog.hadoop.internal.auth.AwsVendedTokenProvider`
  * `fs.s3a.init.access.key`, `fs.s3a.init.secret.key`, `fs.s3a.init.session.token`,
    `fs.s3a.init.credential.expired.time`
  * `fs.unitycatalog.uri`, `fs.unitycatalog.auth.*`, `fs.unitycatalog.credential.prefix`
* renewal disabled: plain `fs.s3a.access.key`, `fs.s3a.secret.key`, `fs.s3a.session.token`
* always: `fs.s3a.path.style.access=true`, `fs.s3(a).impl.disable.cache=true`, and (when
  cred-scoped FS is on) `fs.s3.impl` / `fs.s3a.impl` overridden with
  `io.unitycatalog.hadoop.internal.fs.CredScopedFileSystem`

Every one of those is a JVM-only mechanism: a Hadoop provider class and a Hadoop `FileSystem`
subclass. Nothing in that set can be consumed by C++.

### 1.2 Why the native side cannot see them

Gluten builds the Velox hive-connector config **once per executor process, from `SparkConf` only**
(`cpp/velox/utils/ConfigExtractor.cc`, `getS3HiveConfig`). It maps a fixed list of
`spark.hadoop.fs.s3a.*` keys (plus `spark.hadoop.fs.s3a.bucket.<b>.*`) onto `hive.s3.*`:

```
access.key, secret.key, endpoint, connection.ssl.enabled, path.style.access,
retry.limit, retry.mode, connection.maximum, connection.timeout,
connection.establish.timeout, instance.credentials, iam.role,
iam.role.session.name, endpoint.region, aws.imds.enabled
```

Three consequences:

1. **No session-token channel.** The pinned Velox line (`IBM/velox@dft-2026_08_12`) has no
   session-token key in `S3Config::Keys` at all — the key set is exactly `endpoint`,
   `endpoint.region`, `aws-access-key`, `aws-secret-key`, `path-style-access`, `ssl.enabled`,
   `use-instance-credentials`, `iam-role`, `iam-role-session-name`, `connect-timeout`,
   `socket-timeout`, `max-connections`, `max-attempts`, `retry-mode`, `use-proxy-from-env`,
   `aws-credentials-provider`, `aws-imds-enabled`, `min-part-size`. An STS triple is therefore not
   expressible statically, and an STS access key + secret without the token is rejected by S3 with
   403 — exactly the error above.
2. **Per-table scoping is impossible today.** The config is global, snapshotted at backend init,
   and `S3FileSystem` instances are cached per `(bucket, endpoint)`.
3. **A trap for the obvious workaround.** `ConfigExtractor.cc` maps the env vars
   `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` onto the static keys but ignores
   `AWS_SESSION_TOKEN`. So exporting an STS triple into the executor environment *also* 403s: the
   env AK/SK win over the AWS default chain and the token is dropped.

Velox's credential selection (`S3FileSystem::Impl::getCredentialsProvider`) is, in order:

1. `hive.s3.aws-credentials-provider` → a **factory registered from C++** via
   `filesystems::registerCredentialsProvider(name, factory)`
2. `hive.s3.aws-access-key` + `hive.s3.aws-secret-key` → `SimpleAWSCredentialsProvider`
3. `hive.s3.iam-role` → `STSAssumeRoleCredentialsProvider`
4. `hive.s3.use-instance-credentials` → instance profile
5. otherwise `DefaultAWSCredentialsProviderChain`

Item 1 is the hook this fix uses. Gluten does not register any provider today.

---

## 2. Unblock now, without rebuilding

Pick whichever fits your security posture. None of these are the real fix.

**(a) Keep the scan in the JVM, everything else native.**

```
--conf spark.gluten.sql.columnar.filescan=false
```

The Delta scan falls back to vanilla Spark (correct results, UC creds honoured); joins, aggs and
shuffle stay offloaded. You pay one row→column transition per scan. This is the safe default while
the patch is in flight.

**(b) Give the compute identity its own read access to the bucket/prefix.**

Attach an S3 read policy for
`s3://sd-databricks-prd-workspace-root/user/dp/nontxn/sd/__unitystorage/...` to the EC2 instance
role, then let Velox use the instance profile:

```
--conf spark.hadoop.fs.s3a.instance.credentials=true      # or leave unset and rely on the default chain
```

Requirements: do **not** set `spark.hadoop.fs.s3a.access.key` / `secret.key`, and do **not** export
`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` in the executor env (either one shadows the chain,
per §1.2). If the bucket is reachable through an assumable role instead, this works too and is still
zero-code:

```
--conf spark.hadoop.fs.s3a.iam.role=arn:aws:iam::<acct>:role/<role>
--conf spark.hadoop.fs.s3a.iam.role.session.name=gluten-session
```

This defeats the point of credential vending (the compute gets standing access), so treat it as a
staging/PoC unblock.

**(c) Long-lived AK/SK for the native reader only.** `spark.hadoop.fs.s3a.access.key` /
`secret.key` with a non-STS key pair works today because no session token is needed. Standing
credentials in the Spark command line, visible in the Spark UI environment tab and the event log —
mentioned only for completeness.

---

## 3. Recommended fix: a Gluten credentials provider fed from the JVM

Design goal: native scans use *the same* credentials the JVM resolved for that table, including the
session token, and keep working after the vended credential is renewed.

### 3.0 Confirm the assumption before writing any code

The whole design rests on one thing: the UC-vended `fs.*` properties reach
`HadoopFsRelation.options` for your Delta/UC version. That is what the UC source implies, but verify
it on your cluster first — it costs five minutes and decides whether §3.5 has anything to read:

```scala
// spark-shell, Gluten off or on, does not matter
import org.apache.spark.sql.execution.FileSourceScanExec
val df = spark.table("dp.<schema>.<table>")
val scan = df.queryExecution.executedPlan.collectFirst { case f: FileSourceScanExec => f }.get
scan.relation.options.keys.filter(_.startsWith("fs.")).foreach(println)
// expect fs.s3a.aws.credentials.provider, fs.s3a.init.*, fs.unitycatalog.*
// (or fs.s3a.access.key/secret.key/session.token if renewal is disabled)

// and confirm the chain actually resolves them:
val conf = spark.sessionState.newHadoopConfWithOptions(scan.relation.options)
println(conf.get("fs.s3a.aws.credentials.provider"))
```

If the `fs.*` keys are absent there, they are arriving by another route (e.g. only on the
`DeltaLog`'s own Hadoop conf) and §3.5's extraction point moves accordingly — the rest of the design
is unaffected.

```
driver                                                     executor
──────                                                     ────────
DeltaScanTransformer (relation.options carry fs.* props)
   │  collect the fs.* subset + table location
   ▼
GlutenPartition.s3ScanConf   ───── task serialization ────►  genFirstStageIterator
                                                              │ S3VendedCredentialExtractor:
                                                              │ newHadoopConfWithOptions → hadoop-aws
                                                              │ provider chain → AK/SK/token/expiry
                                                              │ (this is what vanilla Spark's
                                                              │  executors already do)
                                                              │ JNI push
                                                              ▼
                                                        GlutenS3CredentialStore (process-global,
                                                        longest-prefix match, expiry aware)
                                                              ▲ per request
                                                        GlutenVendedCredentialsProvider
                                                        (registered as "gluten-vended";
                                                         selected via hive.s3.aws-credentials-provider)
```

Why this shape:

* **No substrait proto change and no Velox patch.** Everything lands in `cpp/velox`, `backends-velox`
  and `gluten-substrait`. The upstream issue's approach needs both (see §6).
* **Renewal works.** Two reasons. Resolution happens **on the executor at task start**, so every
  task re-asks the Hadoop provider chain — for UC that means `AwsVendedTokenProvider` refreshes from
  the catalog when the credential is near expiry (its `CredentialCache` makes this cheap after the
  first call per JVM). And the AWS SDK calls `GetAWSCredentials()` on every signed request, so a
  newer credential in the store takes effect immediately without evicting the cached
  `S3FileSystem`.
* **Resolving on the executor, not the driver.** This mirrors vanilla Spark exactly: in a
  non-offloaded plan the *executors* read the data files through S3A with these same relation
  options, so they already instantiate the vended provider and already need egress to the UC
  endpoint. Nothing new is required of the deployment. Driver-side resolution would work too but
  would snapshot the credential at planning time and go stale on long stages.
* **Not tied to Delta.** Extraction reads the scan's effective Hadoop configuration rather than any
  catalog API, so on V1 file scans (`HadoopFsRelation`: Delta, Parquet, ORC, CSV) it covers UC
  vending, `AssumedRoleCredentialProvider`, IRSA / web identity and custom
  `AWSCredentialsProvider` implementations alike — which also addresses #10113 / #8170 for those
  sources. Iceberg is **not** covered by the same override: its scan is a V2 `BatchScanExec` with no
  `relation.options`, so it needs its own `getStorageConf` implementation reading the table's
  `FileIO.properties()`. Same channel, one extra override.

### 3.1 Native: credential store

New file `cpp/velox/filesystem/GlutenS3CredentialStore.h/.cc`:

```cpp
namespace gluten {

struct S3Credential {
  std::string accessKey;
  std::string secretKey;
  std::string sessionToken;
  int64_t expiryMillis{0}; // 0 == no expiry known
};

/// Process-global, prefix-keyed credential registry. Keys are normalized S3 URIs
/// ("bucket/prefix"), looked up by longest prefix match so two tables in one
/// bucket resolve independently.
class GlutenS3CredentialStore {
 public:
  static GlutenS3CredentialStore& get();

  void put(const std::string& pathPrefix, S3Credential cred);
  std::optional<S3Credential> find(const std::string& bucket) const;
  std::optional<S3Credential> findForPath(const std::string& bucketAndKey) const;

 private:
  mutable folly::Synchronized<std::map<std::string, S3Credential>> creds_;
};

} // namespace gluten
```

Notes:
* Never log values. Log the prefix and a fingerprint (e.g. last 4 chars of the access key) only.
* Entries are additive and idempotent; a later `put` for the same prefix replaces the credential.

### 3.2 Native: provider + registration

In `cpp/velox/filesystem/GlutenS3FileSystem.cc`:

```cpp
namespace {

constexpr const char* kGlutenVendedProvider = "gluten-vended";

class GlutenVendedCredentialsProvider : public Aws::Auth::AWSCredentialsProvider {
 public:
  explicit GlutenVendedCredentialsProvider(std::string bucket) : bucket_(std::move(bucket)) {}

  Aws::Auth::AWSCredentials GetAWSCredentials() override {
    auto cred = GlutenS3CredentialStore::get().find(bucket_);
    if (!cred.has_value()) {
      // Nothing pushed (yet) for this bucket: fall back to the AWS default chain so
      // instance profiles / env credentials still work.
      return fallback_.GetAWSCredentials();
    }
    Aws::Auth::AWSCredentials out(cred->accessKey, cred->secretKey, cred->sessionToken);
    if (cred->expiryMillis > 0) {
      out.SetExpiration(Aws::Utils::DateTime(static_cast<int64_t>(cred->expiryMillis)));
    }
    return out;
  }

 private:
  const std::string bucket_;
  Aws::Auth::DefaultAWSCredentialsProviderChain fallback_;
};

} // namespace

void registerGlutenS3FileSystem(filesystems::CacheKeyFn cacheKeyFunc) {
  filesystems::registerCredentialsProvider(
      kGlutenVendedProvider,
      [](const filesystems::S3Config& config) -> std::shared_ptr<Aws::Auth::AWSCredentialsProvider> {
        return std::make_shared<GlutenVendedCredentialsProvider>(config.bucket());
      });
  filesystems::registerS3FileSystem(std::move(cacheKeyFunc), glutenS3FileSystemFactory);
}
```

`registerGlutenS3FileSystem()` is already called from `VeloxBackend::initialize`
(`cpp/velox/compute/VeloxBackend.cc`), so no new init hook is needed. Registration is guarded by
`ENABLE_S3` like the rest of the S3 code, and `registerCredentialsProvider` throws on duplicate
names — register exactly once.

### 3.3 Native: config wiring + the env-var bug

In `getS3HiveConfig` (`cpp/velox/utils/ConfigExtractor.cc`):

```cpp
  // Route credential resolution through the Gluten provider when vended
  // credentials are enabled. Bucket-level override is honoured by S3Config.
  const std::string kVeloxS3VendedCredentialsEnabled = "spark.gluten.velox.s3VendedCredentialsEnabled";
  if (conf->get<bool>(kVeloxS3VendedCredentialsEnabled, false)) {
    hiveConfMap[S3Config::baseConfigKey(S3Config::Keys::kCredentialsProvider)] = "gluten-vended";
  }

  // Do not synthesize static credentials from an STS triple: the pinned Velox
  // S3Config has no session-token key, and a token-less STS pair yields 403.
  const bool envHasSessionToken = std::getenv("AWS_SESSION_TOKEN") != nullptr;
  if (!envHasSessionToken) {
    setFromEnvOrConfigIfPresent("AWS_ACCESS_KEY_ID", S3Config::Keys::kAccessKey);
    setFromEnvOrConfigIfPresent("AWS_SECRET_ACCESS_KEY", S3Config::Keys::kSecretKey);
  }
```

New config `spark.gluten.velox.s3VendedCredentialsEnabled`, declared in
`cpp/velox/config/VeloxConfig.h` alongside its siblings (`spark.gluten.velox.s3UseProxyFromEnv`,
`spark.gluten.velox.awsSdkLogLevel`) and mirrored in `VeloxConfig.scala`. Default **off** so the
patch is opt-in; turning it off restores today's behaviour exactly.

Build wiring: `find_awssdk()` and `${AWSSDK_LIBRARIES}` are already linked under `ENABLE_S3`
(`cpp/velox/CMakeLists.txt`), so including `<aws/core/auth/AWSCredentialsProviderChain.h>` needs no
new dependency — only add `filesystem/GlutenS3CredentialStore.cc` to `VELOX_SRCS` in the existing
`if(ENABLE_S3)` block.

Because `hive.s3.aws-credentials-provider` outranks static keys, explicitly-set
`spark.hadoop.fs.s3a.access.key` / `secret.key` would be ignored while the provider is active — the
fallback inside `GetAWSCredentials()` covers the instance-profile / env case but **not** the static
key case. Keep it correct by disabling the provider when static base keys are present, or by
seeding the store with them at init. Prefer the latter: one code path, no surprising precedence.

### 3.4 Native: JNI entry point

`cpp/velox/jni/VeloxJniWrapper.cc`:

```cpp
JNIEXPORT void JNICALL Java_org_apache_gluten_fs_S3CredentialsJniWrapper_updateCredentials(
    JNIEnv* env, jclass, jstring jPrefix, jstring jAccessKey, jstring jSecretKey,
    jstring jSessionToken, jlong jExpiryMillis) {
  JNI_METHOD_START
#ifdef ENABLE_S3
  GlutenS3CredentialStore::get().put(
      jStringToCString(env, jPrefix),
      S3Credential{
          jStringToCString(env, jAccessKey),
          jStringToCString(env, jSecretKey),
          jStringToCString(env, jSessionToken),
          static_cast<int64_t>(jExpiryMillis)});
#endif
  JNI_METHOD_END()
}
```

Java side, `backends-velox/src/main/java/org/apache/gluten/fs/S3CredentialsJniWrapper.java`
(mirrors the existing wrappers in that package; static native, no `Runtime` handle needed since the
store is process-global):

```java
public class S3CredentialsJniWrapper {
  private S3CredentialsJniWrapper() {}

  public static native void updateCredentials(
      String pathPrefix, String accessKey, String secretKey, String sessionToken, long expiryMillis);
}
```

### 3.5 JVM: extraction

`backends-velox/src/main/scala/org/apache/gluten/fs/S3VendedCredentialExtractor.scala`:

```scala
case class S3Credentials(
    pathPrefix: String,      // "bucket/prefix", scheme-stripped, no trailing slash
    accessKey: String,
    secretKey: String,
    sessionToken: String,
    expiryMillis: Long)

object S3VendedCredentialExtractor extends Logging {

  /** Resolves the credentials the JVM would use for `rootPath` under `hadoopConf`. */
  def resolve(rootPath: String, hadoopConf: Configuration): Option[S3Credentials] = {
    val uri = new URI(rootPath)
    if (!isS3Scheme(uri.getScheme)) return None
    try {
      // hadoop-aws 3.4 (SDK v2): CredentialProviderListFactory.createAWSCredentialProviderList
      //   → AwsCredentialsProvider#resolveCredentials → AwsSessionCredentials
      // hadoop-aws 3.3 (SDK v1): S3AUtils.createAWSCredentialProviderSet
      //   → AWSCredentialsProvider#getCredentials → AWSSessionCredentials
      // Reflection keeps one code path across both.
      Some(reflectivelyResolve(uri, hadoopConf))
    } catch {
      case NonFatal(e) =>
        logWarning(s"Could not resolve S3 credentials for $rootPath; " +
          "native scan will fall back to the AWS default chain", e)
        None
    }
  }
}
```

Points that matter:

* On the **driver** only collect inputs, do not resolve: the `fs.*` subset of `relation.options` plus
  the table location. On the **executor**, rebuild a `Configuration` from those entries (there is no
  `SparkSession` to ask, so seed from `SparkEnv.get.hadoopConfiguration` — which already carries the
  session `spark.hadoop.*` — and overlay the shipped `fs.*` entries). That reproduces
  `newHadoopConfWithOptions(relation.options)`, which is exactly what the JVM reader sees.
* Resolving through the provider chain — rather than reading `fs.s3a.access.key` directly — is what
  makes UC's default *renewing* provider (`AwsVendedTokenProvider`, §1.1) work. With renewal on
  there are no static keys to read.
* `pathPrefix` should be the table location (`relation.location.rootPaths.head`), so per-table
  resolution stays correct when two tables share a bucket.
* Expiry: take it from `fs.s3a.init.credential.expired.time` when present, else from the SDK
  credential's expiration, else `0`.

### 3.6 JVM: plumbing to the task

1. `BasicScanExecTransformer` gains

   ```scala
   /** Credentials the native scan needs for this source, keyed by path prefix. */
   def scanCredentials: Seq[S3Credentials] = Nil
   ```

   implemented once in `FileSourceScanExecTransformerBase` over
   `relation.location.rootPaths` — `DeltaScanTransformer` inherits it, no Delta-specific code.

2. `GlutenPartition` (`gluten-substrait/.../GlutenWholeStageColumnarRDD.scala`) gains
   `s3ScanConf: Array[(String, Map[String, String])] = Array.empty` — `(tableLocation, fs.* props)`
   per scanned source. It is a plain case class carried in the task closure, so this needs no proto
   or serializer change.

3. `VeloxIteratorApi.genPartitions` already receives `leaves: Seq[LeafTransformSupport]` — collect
   `scanCredentialConf` from them (driver side, once per job) and put it on each partition.

4. `VeloxIteratorApi.genFirstStageIterator` resolves and pushes before
   `transKernel.createKernelWithBatchIterator(...)`:

   ```scala
   partition.s3ScanConf.foreach {
     case (location, props) =>
       S3VendedCredentialExtractor.resolve(location, props).foreach { c =>
         S3CredentialsJniWrapper.updateCredentials(
           c.pathPrefix, c.accessKey, c.secretKey, c.sessionToken, c.expiryMillis)
       }
   }
   ```

   Resolution is per task, but the underlying provider caches per JVM, so the cost is one UC round
   trip per executor per credential TTL — the same profile vanilla Spark has.

5. Native writes (`VeloxParquetDataSourceS3`) build their hive config through the same
   `createHiveConnectorConfig`, so they pick up the provider automatically once the store is
   populated. Push credentials on the write path too if you offload writes to UC-managed locations.

### 3.7 Behaviour when extraction fails

Do not let a failed extraction turn into a 403 storm. If the scan's conf indicates vended
credentials (an `fs.s3a.aws.credentials.provider` that is not one of the AWS/Hadoop built-ins, or
`fs.s3a.session.token` present) **and** extraction returned nothing, fail native validation for
that scan so Gluten falls back to vanilla Spark for it. Gate the whole feature on the config from
§3.3 so operators can turn it off.

---

## 3.8 Implementation status in this working tree

§3 is implemented. Files touched:

| File | Change |
|---|---|
| `cpp/velox/filesystem/GlutenS3CredentialStore.h/.cc` | new — process-global, prefix-keyed credential store |
| `cpp/velox/filesystem/GlutenS3FileSystem.cc` | `GlutenVendedCredentialsProvider`, registered as `gluten-vended`; `getCredentialsProvider` now resolves that name instead of hard-failing (it previously rejected *any* custom provider, which would have broken async multipart writes) |
| `cpp/velox/utils/ConfigExtractor.cc` | sets `hive.s3.aws-credentials-provider` when enabled; stops mapping env `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` when `AWS_SESSION_TOKEN` is present (§1.2) |
| `cpp/velox/jni/VeloxJniWrapper.cc` | `Java_org_apache_gluten_fs_S3CredentialsJniWrapper_updateCredentials` |
| `cpp/velox/CMakeLists.txt` | new source under `if(ENABLE_S3)` |
| `backends-velox/.../fs/S3CredentialsJniWrapper.java` | new — JNI declaration |
| `backends-velox/.../fs/S3VendedCredentialExtractor.scala` | new — reflective hadoop-aws provider-chain resolution (SDK v2 then v1) |
| `backends-velox/.../config/VeloxConfig.scala` | `spark.gluten.velox.s3VendedCredentialsEnabled` (static, default false) |
| `backends-velox/.../velox/VeloxIteratorApi.scala` | collects `getStorageConf` in `genPartitions`; resolves + pushes credentials per task in `genFirstStageIterator` |
| `gluten-substrait/.../BasicScanExecTransformer.scala` | `getStorageConf` hook, default empty |
| `gluten-substrait/.../FileSourceScanExecTransformer.scala` | implements it from `relation.options` (`fs.*`) + root paths |
| `gluten-substrait/.../GlutenWholeStageColumnarRDD.scala` | `GlutenPartition.storageConf` (appended with a default, so the ClickHouse call site is unaffected) |
| `docs/velox-configuration.md` | generated table row for the new conf |

Verified so far:

* JVM side **compiles** and passes scalastyle:
  `./build/mvn -Pbackends-velox -Pspark-4.1 -Pjava-17 -Pscala-2.13 -Dmaven.compiler.release=17 -pl backends-velox -am -DskipTests compile`
* `./dev/format-scala-code.sh` is a no-op on these changes (already formatted).

Not verified / not done:

* **The C++ has never been compiled** — it needs the native toolchain plus a built Velox, so it must
  be built on a Linux box before trusting it.
* `./dev/format-cpp-code.sh` not run (needs clang-format 15).
* No unit test yet. AGENTS.md expects one; the cheapest is a gtest over `GlutenS3CredentialStore`
  (put / bucket lookup / longest-prefix lookup / refresh) in `cpp/velox/tests`.
* Iceberg / V2 scans and the native write path are not wired (§3.6 item 5, §3.7).
* End-to-end behavior against Unity Catalog is untested; run §3.0 first.

---

## 4. Limitations to document with the patch

* **Refresh granularity is per task, not per request.** Resolving on the executor at task start
  (§3.6) means a task always begins with a valid credential — this is strictly better than the
  planning-time snapshot that the upstream issue and `datafusion-comet#3523` accept. What is still
  not covered: a *single task* that runs longer than the remaining TTL. Follow-up if you hit it: a
  JNI upcall so the C++ provider can ask the JVM to re-resolve inside `GetAWSCredentials()`.
* **Executors need egress to the UC endpoint.** Already true for vanilla Spark on the same tables
  (executors read data files with the vended provider), so this is not a new requirement — but it is
  a real one if you lock down executor networking.
* **One credential per prefix.** Longest-prefix match handles two tables in one bucket. Overlapping
  prefixes with different credentials (a table located inside another table's prefix) resolve to the
  most specific entry.
* **Store is process-global.** In `local[*]` the driver and executors share it; that is fine and
  actually desirable.
* **Secrets hygiene.** Credentials travel in the task closure (already true for Hadoop conf
  broadcast in vanilla Spark) and live in native memory. Never log them; do not put them in
  `SparkConf`, which is exposed in the Spark UI environment tab and the event log.

---

## 5. Verification

```bash
# Native + jar rebuild (S3 must be on).
export PROMPT_ALWAYS_RESPOND=y
./dev/buildbundle-veloxbe.sh --enable_vcpkg=ON --enable_s3=ON \
  --enable_gcs=OFF --enable_hdfs=OFF --enable_abfs=OFF \
  -Pspark-4.1 -Pjava-17 -Pscala-2.13 -Dmaven.compiler.release=17

# Native unit test for the store/provider (extend the existing S3 FS test).
./dev/builddeps-veloxbe.sh --build_tests=ON   # then run cpp/velox/tests/GlutenS3FileSystemTest

# Formatting and headers, per AGENTS.md.
./dev/format-scala-code.sh
./dev/format-cpp-code.sh        # clang-format 15.x only
./dev/check.py header main --fix
```

Turn the feature on at runtime (add to the existing `spark-shell` command, nothing else changes):

```
--conf spark.gluten.velox.s3VendedCredentialsEnabled=true
```

Functional test: MinIO supports `AssumeRole`, so an STS triple can be produced in a UT. Add a suite
under `backends-velox` (model it on `backends-clickhouse/.../s3/S3AuthSuite.scala` and
`MinioTestHelper`) that

1. writes a Delta table to MinIO,
2. supplies AK/SK/session-token only through the *relation options*, not `SparkConf`,
3. asserts the query returns correct rows **and** the plan still contains `DeltaScanTransformer`
   (i.e. it was not silently offloaded back to Spark).

Then confirm on the real setup: run the failing `SELECT ... LIMIT` and check the plan shows a native
scan with no 403.

---

## 6. Per-table variants, and what the current Velox pin already gives you

### 6.1 The TokenProvider path is wired end to end — except for S3 itself

Re-checked at `IBM/velox@dft-2026_08_12`:

| Piece | State |
|---|---|
| `filesystems::TokenProvider` / `AccessToken` / `AccessTokenKey` (`velox/common/file/TokenProvider.h`) | present |
| `QueryCtx::create(..., tokenProvider)` (8th arg) and `QueryCtx::Builder::tokenProvider()`, `fsTokenProvider()` | present |
| `ConnectorQueryCtx(..., tokenProvider)` → `fsTokenProvider()` (`velox/connectors/Connector.h`) | present |
| `FileSplitReader::createReader` builds `FileHandleKey{filename, connectorQueryCtx_->fsTokenProvider()}` and stamps `kDbNameKey` / `kTableNameKey` into `fileProperties.fileReadOps` | present |
| `FileHandleKey` equality **and** hash fold in `tokenProvider->equals()` / `->hash()` — credential identity keys the file-handle cache | present |
| `FileHandleGenerator::operator()` sets `options.tokenProvider = key.tokenProvider` before `openFileForRead` | present |
| `S3FileSystem::openFileForRead` consuming `options.tokenProvider`; per-credential S3 client cache; `hive.s3.session-token` | **missing** |

So the only gap on the read path is inside the S3 filesystem. Gluten currently drops the handle
anyway: `WholeStageResultIterator::createNewVeloxQueryCtx`
(`cpp/velox/compute/WholeStageResultIterator.cc`) calls `QueryCtx::create(...)` with seven arguments
and omits the token provider. Splits are already materialised into `splits_` by then, so this is a
viable attach point for a per-table provider.

### 6.2 Variant B — upstream #12701's shape

Extract at split planning → carry in a **new** `ReadRel.LocalFiles.read_properties` map → parse onto
`SplitInfo` → install a `filesystems::TokenProvider` on `QueryCtx` → patch Velox's `S3FileSystem`.

Cost, given §6.1:

* a substrait proto change in `gluten-substrait/.../algebra.proto` — the existing `fileProperties`
  message carries only `fileSize` / `modificationTime`, so credentials do not fit;
* a Velox patch, but a **narrow** one now: only S3 consumption of `FileOptions::tokenProvider`, a
  client cache keyed by credential fingerprint, and (optionally) the `hive.s3.session-token` key.
  Everything upstream of `openFileForRead` already exists;
* still snapshots credentials at planning, so renewal remains unsolved.

Gain: strict per-split credential identity, and the file-handle cache already distinguishes
credentials so two tables in one bucket cannot alias.

### 6.3 Variant C — per-table, entirely inside Gluten

`GlutenS3FileSystem` (`cpp/velox/filesystem/GlutenS3FileSystem.{h,cc}`) already subclasses
`S3FileSystem` and already overrides `openFileForWrite`. `S3ReadFile` is public velox API
(`S3ReadFile(std::string_view path, Aws::S3::S3Client* client)` plus `initialize(options)`), and
`aws-sdk-cpp` is already linked under `ENABLE_S3`. So Gluten can:

1. attach its own `filesystems::TokenProvider` (backed by the §3.1 store) at
   `createNewVeloxQueryCtx`, keyed by table identity — `FileSplitReader` already supplies
   `kDbNameKey` / `kTableNameKey`;
2. override `GlutenS3FileSystem::openFileForRead` to read `options.tokenProvider`, look up or build
   an `Aws::S3::S3Client` for that credential in a Gluten-owned cache, and return
   `S3ReadFile(path, client)`.

No Velox patch, no proto change, and full per-table isolation. The cost is that Gluten reimplements
the client construction that lives in velox's private `S3FileSystem::Impl` (endpoint, region,
retry strategy, payload signing, proxy, IMDS, timeouts — roughly 100 lines) and has to track drift
in it. Reasonable as a stepping stone or if you need per-table isolation before the Velox patch
lands.

### 6.4 Which to pick

Start with §3: smallest surface, no Velox or proto changes, and it is the only variant that handles
credential **renewal**, which matters most for UC (short-TTL vended credentials). Move to §6.3 if
you hit two-different-credentials-in-one-bucket, and to §6.2 if/when the Velox S3 patch is upstreamed
— §3's credential store is the shared component in all three, so the migration is incremental.

---

## 7. Version note on your build

On `main`, the `spark-4.1` profile pins Spark **4.1.1** and `delta-spark_4.1` **4.1.0** with
`delta.binary.version=40` (`pom.xml`), so the Delta shim sources it compiles are
`gluten-delta/src-delta40`. Running against Delta 4.3.0 jars is outside the tested matrix: `DeltaParquetFileFormat`, deletion-vector metadata and column-mapping internals are
touched directly by `DeltaScanTransformer` and `DeltaDeletionVectorScanInfo`, so a mismatch usually
shows up as a `NoSuchMethodError` or a silent fallback rather than a clean error. Worth pinning
Delta to the profile version while you validate the credential fix, so you are debugging one thing
at a time.

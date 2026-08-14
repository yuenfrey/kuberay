package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	"github.com/go-logr/zapr"
	routev1 "github.com/openshift/api/route/v1"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	k8szap "sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	configapi "github.com/ray-project/kuberay/ray-operator/apis/config/v1alpha1"
	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/batchscheduler"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/metrics"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/internal/managercache"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
	webhooks "github.com/ray-project/kuberay/ray-operator/pkg/webhooks/v1"
)

// ========================================================================
// 全局变量
// ========================================================================
// scheme: K8s 的"类型注册表"。所有 Operator 要操作的资源类型（包括 CRD）
//   都必须注册到 scheme 中，Manager 才能识别和序列化/反序列化它们。
// setupLog: 启动阶段专用的 logger，带 "setup" 前缀。
// userAgent: 发送给 K8s API Server 的 User-Agent 头，便于在审计日志中识别请求来源。
var (
	scheme    = runtime.NewScheme()
	setupLog  = ctrl.Log.WithName("setup")
	userAgent = fmt.Sprintf("kuberay-operator/%s", utils.KUBERAY_VERSION)
)

// ========================================================================
// init(): Scheme 注册（程序启动时自动执行，早于 main）
// ========================================================================
// 将所有需要的 K8s 资源类型注册到 scheme 中。
// 如果不注册，Manager 的 Client/Cache 就无法识别对应的 GVK（Group/Version/Kind），
// 调用 Get/List/Create 等操作时会报错。
func init() {
	// 注册 K8s 内置资源（Pod, Service, Deployment 等）
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	// 注册 KubeRay 自定义 CRD 类型（RayCluster, RayJob, RayService, RayCronJob）
	utilruntime.Must(rayv1.AddToScheme(scheme))
	// 注册 OpenShift Route 类型（用于在 OpenShift 上暴露 Ray Dashboard）
	utilruntime.Must(routev1.Install(scheme))
	// 注册 K8s 原生 Batch Job 类型（RayJob 控制器会创建 K8s Job 来提交 Ray 任务）
	utilruntime.Must(batchv1.AddToScheme(scheme))
	// 注册 Operator 自身的配置 API 类型（用于配置文件的反序列化）
	utilruntime.Must(configapi.AddToScheme(scheme))
	// 注册 cert-manager 类型（用于 mTLS 证书自动管理）
	utilruntime.Must(certmanagerv1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

func main() {
	// ====================================================================
	// 第一阶段：命令行参数定义
	// ====================================================================
	// 这些变量将从命令行 flags 或配置文件中获取值，
	// 最终统一汇聚到 configapi.Configuration 结构体中。
	var metricsAddr string             // Prometheus 指标端点的监听地址
	var enableLeaderElection bool      // 是否启用 Leader 选举（多副本部署时确保只有一个活跃的 Operator）
	var leaderElectionNamespace string // Leader 选举锁（Lease 资源）所在的命名空间
	var probeAddr string               // 健康检查/就绪检查端点的监听地址
	var reconcileConcurrency int       // Reconcile 循环的最大并发数（每个 Controller 共享）
	var watchNamespace string          // 限制 Operator 只 Watch 指定命名空间（逗号分隔），为空则 Watch 所有命名空间
	var forcedClusterUpgrade bool      // 已废弃的参数，保留仅为向后兼容
	var logFile string                 // 日志文件路径，为空则只输出到 stdout
	var logFileEncoder string          // 日志文件的编码格式（json 或 console）
	var logStdoutEncoder string        // 标准输出的日志编码格式
	var useKubernetesProxy bool        // 是否使用 K8s Proxy 子资源连接 Ray Head 节点
	var configFile string              // 结构化配置文件路径（如果设置，则忽略命令行 flags）
	var featureGates string            // Feature Gate 开关，格式：FeatureA=true,FeatureB=false
	var enableBatchScheduler bool      // 已废弃，请使用 --batch-scheduler
	var batchScheduler string          // 批量调度器名称（volcano/yunikorn/kai-scheduler）
	var enableMetrics bool             // 是否启用控制面 Prometheus 指标
	var qps float64                    // 访问 K8s API Server 的 QPS 限流值
	var burst int                      // 访问 K8s API Server 的最大突发请求数

	// ====================================================================
	// 注册命令行 flags
	// ====================================================================
	// TODO: remove flag-based config once Configuration API graduates to v1.
	flag.StringVar(&metricsAddr, "metrics-addr", configapi.DefaultMetricsAddr, "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", configapi.DefaultProbeAddr, "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "enable-leader-election", configapi.DefaultEnableLeaderElection,
		"Enable leader election for controller manager. Enabling this will ensure there is only one active controller manager.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace where the leader election resource lives. Defaults to the pod namespace if not set.")
	flag.IntVar(&reconcileConcurrency, "reconcile-concurrency", configapi.DefaultReconcileConcurrency, "max concurrency for reconciling")
	flag.StringVar(
		&watchNamespace,
		"watch-namespace",
		"",
		"Specify a list of namespaces to watch for custom resources, separated by commas. If left empty, all namespaces will be watched.")
	flag.BoolVar(&forcedClusterUpgrade, "forced-cluster-upgrade", false,
		"(Deprecated) Forced cluster upgrade flag")
	flag.StringVar(&logFile, "log-file-path", "",
		"Synchronize logs to local file")
	flag.StringVar(&logFileEncoder, "log-file-encoder", "json",
		"Encoder to use for log file. Valid values are 'json' and 'console'. Defaults to 'json'")
	flag.StringVar(&logStdoutEncoder, "log-stdout-encoder", "json",
		"Encoder to use for logging stdout. Valid values are 'json' and 'console'. Defaults to 'json'")
	flag.BoolVar(&enableBatchScheduler, "enable-batch-scheduler", false,
		"(Deprecated) Enable batch scheduler. Currently is volcano, which supports gang scheduler policy. Please use --batch-scheduler instead.")
	flag.StringVar(&batchScheduler, "batch-scheduler", "",
		"Batch scheduler name, supported values are volcano, yunikorn, kai-scheduler.")
	flag.StringVar(&configFile, "config", "", "Path to structured config file. Flags are ignored if config file is set.")
	flag.BoolVar(&useKubernetesProxy, "use-kubernetes-proxy", false,
		"Use Kubernetes proxy subresource when connecting to the Ray Head node.")
	flag.StringVar(&featureGates, "feature-gates", "", "A set of key=value pairs that describe feature gates. E.g. FeatureOne=true,FeatureTwo=false,...")
	flag.BoolVar(&enableMetrics, "enable-metrics", false, "Enable the emission of control plane metrics.")
	flag.Float64Var(&qps, "qps", float64(configapi.DefaultQPS), "The QPS value for the client communicating with the Kubernetes API server.")
	flag.IntVar(&burst, "burst", configapi.DefaultBurst, "The maximum burst for throttling requests from this client to the Kubernetes API server.")

	// 初始化 zap 日志选项，使用 ISO8601 时间格式
	opts := k8szap.Options{
		TimeEncoder: zapcore.ISO8601TimeEncoder,
	}
	// 将 zap 的 flags（如 --zap-log-level）也绑定到命令行
	opts.BindFlags(flag.CommandLine)
	// 解析所有命令行参数
	flag.Parse()

	// ====================================================================
	// 第二阶段：配置收集 —— 将 flags 或配置文件统一到 config 结构体
	// ====================================================================
	// 两条路径最终都汇聚到同一个 config 变量：
	//   路径 A：指定了 --config 文件 → 从文件反序列化
	//   路径 B：未指定配置文件 → 逐个从 flag 变量赋值
	var config configapi.Configuration
	if configFile != "" {
		// 路径 A：从配置文件加载（会忽略所有命令行 flags）
		var err error
		configData, err := os.ReadFile(configFile)
		exitOnError(err, "failed to read config file")

		// decodeConfig 使用 K8s 的序列化框架，将 YAML/JSON 反序列化为 Configuration 结构体
		config, err = decodeConfig(configData, scheme)
		exitOnError(err, "failed to decode config file")
	} else {
		// 路径 B：从命令行 flags 逐个填充 config 字段
		config.MetricsAddr = metricsAddr
		config.ProbeAddr = probeAddr
		config.EnableLeaderElection = &enableLeaderElection
		config.LeaderElectionNamespace = leaderElectionNamespace
		config.ReconcileConcurrency = reconcileConcurrency
		config.WatchNamespace = watchNamespace
		config.LogFile = logFile
		config.LogFileEncoder = logFileEncoder
		config.LogStdoutEncoder = logStdoutEncoder
		config.EnableBatchScheduler = enableBatchScheduler
		config.BatchScheduler = batchScheduler
		config.UseKubernetesProxy = useKubernetesProxy
		// 通过环境变量控制是否在 RayJob 完成后自动删除 CR
		config.DeleteRayJobAfterJobFinishes = os.Getenv(utils.DELETE_RAYJOB_CR_AFTER_JOB_FINISHES) == "true"
		config.EnableMetrics = enableMetrics
		config.QPS = &qps
		config.Burst = &burst
	}

	// ====================================================================
	// 第三阶段：日志系统初始化
	// ====================================================================
	// 创建标准输出的日志编码器（json 或 console 格式）
	stdoutEncoder, err := newLogEncoder(logStdoutEncoder)
	exitOnError(err, "failed to create log encoder for stdout")
	opts.Encoder = stdoutEncoder

	if config.LogFile != "" {
		// 如果指定了日志文件，创建一个"双写"logger：同时写入 stdout 和文件
		// 使用 lumberjack 实现日志文件的自动轮转（按大小/数量/天数）
		fileWriter := &lumberjack.Logger{
			Filename:   config.LogFile,
			MaxSize:    500, // megabytes
			MaxBackups: 10,  // files
			MaxAge:     30,  // days
		}

		fileEncoder, err := newLogEncoder(logFileEncoder)
		exitOnError(err, "failed to create log encoder for file")

		// 创建一个 Tee（T型管道）logger，将日志同时发送到两个 Core：
		//   1. 原始的 stdout core
		//   2. 文件 core（只写 Info 及以上级别）
		k8sLogger := k8szap.NewRaw(k8szap.UseFlagOptions(&opts))
		zapOpts := append(opts.ZapOpts, zap.AddCallerSkip(1))
		combineLogger := zap.New(zapcore.NewTee(
			k8sLogger.Core(),
			zapcore.NewCore(fileEncoder, zapcore.AddSync(fileWriter), zap.InfoLevel),
		)).WithOptions(zapOpts...)
		combineLoggerR := zapr.NewLogger(combineLogger)

		// 设置为 controller-runtime 的全局 logger
		ctrl.SetLogger(combineLoggerR)

		// By default, the log from kubernetes/client-go is not json format.
		// This will apply the logger to kubernetes/client-go and change it to json format.
		// 将同一个 logger 也设置给 client-go 的 klog，统一日志格式
		klog.SetLogger(combineLoggerR)
	} else {
		// 仅输出到 stdout 的简单模式
		k8sLogger := k8szap.New(k8szap.UseFlagOptions(&opts))
		ctrl.SetLogger(k8sLogger)

		// By default, the log from kubernetes/client-go is not json format.
		// This will apply the logger to kubernetes/client-go and change it to json format.
		klog.SetLogger(k8sLogger)
	}

	// 废弃参数的兼容性处理：仅打印警告日志
	if forcedClusterUpgrade {
		setupLog.Info("Deprecated feature flag forced-cluster-upgrade is enabled, which has no effect.")
	}

	// ====================================================================
	// 第四阶段：配置校验与 Feature Gate 设置
	// ====================================================================
	// 校验批量调度器配置是否合法（如同时设置了 enableBatchScheduler 和 batchScheduler 会冲突）
	// validate the batch scheduler configs,
	// exit with error if the configs is invalid.
	if err := configapi.ValidateBatchSchedulerConfig(setupLog, config); err != nil {
		exitOnError(err, "batch scheduler configs validation failed")
	}

	// 解析并设置 Feature Gate（功能开关）
	// Feature Gate 是 K8s 社区常用的渐进式发布机制，允许按需开启/关闭实验性功能
	if err := utilfeature.DefaultMutableFeatureGate.Set(featureGates); err != nil {
		exitOnError(err, "Unable to set flag gates for known features")
	}
	// 打印当前所有 Feature Gate 的状态
	features.LogFeatureGates(setupLog)

	// 如果启用了 RayService 增量升级功能，需要额外注册 Gateway API 类型到 scheme
	// 因为增量升级依赖 Gateway API 的 HTTPRoute 来实现流量分割
	if features.Enabled(features.RayServiceIncrementalUpgrade) {
		utilruntime.Must(gwv1.Install(scheme))
	}

	// SidecarSubmitterRestart 功能需要 K8s 1.35+ 的 ContainerRestartRules 特性
	// 这里做版本前置检查，不满足则直接退出，避免运行时出现难以排查的问题
	// Although ContainerRestartPolicy is introduced in Kubernetes v1.34 as an alpha feature, which requires
	// manually enabling the ContainerRestartRules feature gate, it becomes beta in v1.35.
	// We require v1.35+ to avoid asking users to opt in to a separate K8s feature gate.
	// NOTE: this checks the API server version only. Please make sure worker nodes are also v1.35+,
	// as kubelets are allowed to be up to 3 minor versions older per the Kubernetes version skew policy.
	// If ContainerRestartRules is not enabled on a kubelet, the per-container restart policy on the
	// submitter container will be ignored. In this scenario, if the submitter container exit on failure,
	// a 30-second timeout will be applied by the operator and could incorrectly mark the RayJob as Failed
	// even if the Ray job is still running.
	if features.Enabled(features.SidecarSubmitterRestart) {
		serverVersion, err := utils.GetKubernetesVersion()
		if err != nil {
			exitOnError(err, "SidecarSubmitterRestart feature gate enabled but unable to detect K8s version. Feature requires K8s 1.35+.")
		}
		isAtLeast, err := utils.IsK8sVersionAtLeast(serverVersion, 1, 35, 0)
		if err != nil {
			exitOnError(err, "Failed to compare K8s version.")
		}
		if !isAtLeast {
			exitOnError(fmt.Errorf("current version %s is below 1.35", serverVersion.GitVersion),
				"SidecarSubmitterRestart feature gate requires K8s 1.35+")
		}
	}

	// ====================================================================
	// 第五阶段：构建 Manager Options（Manager 的配置参数）
	// ====================================================================
	// Manager 是 controller-runtime 的核心，负责管理所有 Controller 的生命周期。
	// 它内部持有：K8s Client、Informer Cache、Scheme、事件循环、Leader 选举等。
	// Manager options
	options := ctrl.Options{
		Cache: cache.Options{
			// DefaultNamespaces: 限制 Informer 只 Watch 指定命名空间
			// 如果为空 map，则 Watch 所有命名空间
			DefaultNamespaces: map[string]cache.Config{},
		},
		// Scheme: 告诉 Manager 它需要识别哪些资源类型
		Scheme: scheme,
		Metrics: metricsserver.Options{
			// Prometheus 指标服务器的监听地址
			BindAddress: config.MetricsAddr,
		},
		// 健康检查端点地址（K8s Liveness/Readiness Probe 会访问这里）
		HealthProbeBindAddress:  config.ProbeAddr,
		// 是否启用 Leader 选举（多副本部署时防止脑裂）
		LeaderElection:          *config.EnableLeaderElection,
		// Leader 选举锁的唯一标识（会创建一个同名的 Lease 资源）
		LeaderElectionID:        "ray-operator-leader",
		LeaderElectionNamespace: config.LeaderElectionNamespace,
	}

	// ====================================================================
	// 配置 Manager Cache 的精细化过滤
	// ====================================================================
	// Manager Cache
	// Set the informers label selectors to narrow the scope of the resources being watched and cached.
	// This improves the scalability of the system, both for KubeRay itself by reducing the size of the
	// informers cache, and for the API server / etcd, by reducing the number of watch events.
	// For example, KubeRay is only interested in:
	// - the batch Jobs it creates when reconciling RayJobs (app.kubernetes.io/created-by=kuberay-operator), and
	// - Ray-managed Pods (ray.io/node-type in head|worker|redis-cleanup).
	// These labels are provided to the manager cache as selectors for Job and Pod resources.
	//
	// 通过 Label Selector 过滤 Informer 缓存的资源范围，提升性能：
	//   - Pod 只缓存带有 ray.io/node-type 标签的（即 Ray 管理的 Pod）
	//   - Job 只缓存带有 app.kubernetes.io/created-by=kuberay-operator 标签的
	// 这样可以大幅减少 Informer 缓存大小和 API Server 的 Watch 事件量
	selectorsByObject, err := managercache.K8sControllerRuntimeCacheSelectors()
	exitOnError(err, "unable to build manager cache ByObject")
	options.Cache.ByObject = selectorsByObject

	// 处理 watchNamespace 配置：决定 Operator 监听哪些命名空间的 CRD 资源
	if watchNamespaces := strings.Split(config.WatchNamespace, ","); len(watchNamespaces) == 1 { // It is not possible for len(watchNamespaces) == 0 to be true. The length of `strings.Split("", ",")` is still 1.
		if watchNamespaces[0] == "" {
			// 未设置 watchNamespace → Watch 所有命名空间（集群级别）
			setupLog.Info("Flag watchNamespace is not set. Watch custom resources in all namespaces.")
		} else {
			// 设置了单个命名空间 → 只 Watch 该命名空间
			setupLog.Info("Only watch custom resources in the namespace.", "namespace", watchNamespaces[0])
			options.Cache.DefaultNamespaces[watchNamespaces[0]] = cache.Config{}
		}
	} else {
		// 设置了多个命名空间（逗号分隔） → Watch 多个指定命名空间
		setupLog.Info("Only watch custom resources in multiple namespaces.", "namespaces", watchNamespaces)
		for _, namespace := range watchNamespaces {
			options.Cache.DefaultNamespaces[namespace] = cache.Config{}
		}
	}

	// ====================================================================
	// 第六阶段：创建 Manager 实例
	// ====================================================================
	setupLog.Info("Setup manager")
	// 获取 K8s REST 配置（从 ServiceAccount Token 或 kubeconfig 文件自动获取）
	restConfig := ctrl.GetConfigOrDie()
	// 设置 User-Agent，便于在 API Server 审计日志中追踪请求来源
	restConfig.UserAgent = userAgent
	// 设置访问 API Server 的限流参数
	// QPS: 每秒允许的请求数（平均值）
	restConfig.QPS = float32(*config.QPS)
	// Burst: 突发请求的最大数量（令牌桶的容量）
	restConfig.Burst = *config.Burst

	// 在注册 mTLS 控制器之前，先检测集群中是否安装了 cert-manager
	// 如果 cert-manager 未安装但仍注册了 mTLS 控制器，其 Certificate/Issuer 类型的
	// Informer 缓存永远无法同步，会导致 Manager 启动超时
	// Check if cert-manager API is available before registering the mTLS controller.
	// If cert-manager is not installed, the controller's Certificate/Issuer cache would
	// never sync and the manager would fail to start (e.g. in E2E environments without cert-manager).
	certManagerAvailable := certManagerAPIAvailable(restConfig)

	// 创建 Manager 实例 —— Operator 的核心中枢
	// Manager 内部会自动创建：K8s Client、Informer Cache、事件循环等
	mgr, err := ctrl.NewManager(restConfig, options)
	exitOnError(err, "unable to start manager")

	// 注册系统信号处理器（SIGTERM/SIGINT）
	// 返回的 ctx 在收到终止信号时会被 cancel，触发优雅关闭
	ctx := ctrl.SetupSignalHandler()

	// ====================================================================
	// 第七阶段：初始化跨 Controller 共享的组件
	// ====================================================================
	// 这些组件会被多个 Controller 共享使用，所以在注册 Controller 之前先创建好

	// ---- 7a. Prometheus 指标管理器 ----
	// 每种 CRD 各有一个 MetricsManager，负责收集和暴露自定义 Prometheus 指标
	// （如 RayCluster 的节点数、RayJob 的运行状态等）
	var rayClusterMetricsManager *metrics.RayClusterMetricsManager
	var rayJobMetricsManager *metrics.RayJobMetricsManager
	var rayServiceMetricsManager *metrics.RayServiceMetricsManager
	var batchSchedulerManager *batchscheduler.SchedulerManager
	if config.EnableMetrics {
		// 获取 Manager 内部的 K8s Client（带缓存的读 + 直连的写）
		mgrClient := mgr.GetClient()
		// 创建三个 MetricsManager，它们会定期从 K8s 拉取 CRD 状态并更新指标
		rayClusterMetricsManager = metrics.NewRayClusterMetricsManager(ctx, mgrClient)
		rayJobMetricsManager = metrics.NewRayJobMetricsManager(ctx, mgrClient)
		rayServiceMetricsManager = metrics.NewRayServiceMetricsManager(ctx, mgrClient)
		// 注册到 controller-runtime 的 Prometheus Registry
		// 这样 /metrics 端点就会暴露这些自定义指标
		ctrlmetrics.Registry.MustRegister(
			rayClusterMetricsManager,
			rayJobMetricsManager,
			rayServiceMetricsManager,
		)
	}

	// ---- 7b. 批量调度器管理器 ----
	// 支持 Volcano、Yunikorn、Kai-scheduler 等批量调度器
	// 用于实现 Gang Scheduling（一组 Pod 要么全部调度成功，要么全部不调度）
	batchSchedulerManager, err = batchscheduler.NewSchedulerManager(ctx, config, restConfig, mgr.GetClient())
	exitOnError(err, "unable to create batch scheduler manager")
	// 将批量调度器所需的自定义资源类型（如 Volcano 的 PodGroup）注册到 scheme
	batchSchedulerManager.AddToScheme(mgr.GetScheme())

	// ---- 7c. 集群类型探测 ----
	// 检测当前集群是 OpenShift 还是标准 Kubernetes
	// OpenShift 使用 Route 资源暴露服务，标准 K8s 使用 Ingress
	// TODO: Remove isOpenShift and related reconciler options once Gateway API support is mature
	// and Route-based dashboard access is no longer needed.
	// See: https://github.com/ray-project/kuberay/pull/4365#issuecomment-4143407845
	isOpenShift, err := utils.IsOpenShiftCluster(restConfig)
	exitOnError(err, "unable to detect cluster type (OpenShift vs Kubernetes)")

	// ====================================================================
	// 第八阶段：注册 Controllers（控制器）
	// ====================================================================
	// 每个 CRD 对应一个 Controller（Reconciler），负责：
	//   1. Watch 该 CRD 资源的变化事件（Create/Update/Delete）
	//   2. 执行 Reconcile 循环：比较"期望状态"和"实际状态"，做出调整
	// 所有 Controller 都注册到同一个 Manager 中，由 Manager 统一管理生命周期。

	// ---- 8a. RayCluster Controller ----
	// 职责：根据 RayCluster CR 的 Spec，创建/更新/删除 Head Pod 和 Worker Pod，
	//       管理 Service、Ingress/Route、ConfigMap 等关联资源
	rayClusterOptions := ray.RayClusterReconcilerOptions{
		HeadSidecarContainers:    config.HeadSidecarContainers,    // Head Pod 额外注入的 Sidecar 容器
		WorkerSidecarContainers:  config.WorkerSidecarContainers,  // Worker Pod 额外注入的 Sidecar 容器
		IsOpenShift:              isOpenShift,                     // 是否为 OpenShift 集群
		UseIngressOnOpenShift:    utils.ShouldUseIngressOnOpenShift(), // OpenShift 上是否使用 Ingress 而非 Route
		RayClusterMetricsManager: rayClusterMetricsManager,        // Prometheus 指标管理器
		BatchSchedulerManager:    batchSchedulerManager,           // 批量调度器管理器
		DefaultContainerEnvs:     config.DefaultContainerEnvs,     // 默认注入到所有容器的环境变量
		DefaultPodAnnotations:    config.DefaultPodAnnotations,    // 默认注入到所有 Pod 的 Annotation
		DefaultPodLabels:         config.DefaultPodLabels,         // 默认注入到所有 Pod 的 Label
		CertManagerAvailable:     certManagerAvailable,            // cert-manager 是否可用
	}
	// NewReconciler 创建 Controller 实例 → SetupWithManager 注册到 Manager
	// SetupWithManager 内部会调用 ctrl.NewControllerManagedBy(mgr).For(&rayv1.RayCluster{}).Owns(&corev1.Pod{})...
	// 告诉 Manager：当 RayCluster CR 或其拥有的 Pod 发生变化时，触发 Reconcile
	exitOnError(ray.NewReconciler(mgr, rayClusterOptions).SetupWithManager(mgr, config.ReconcileConcurrency),
		"unable to create controller", "controller", "RayCluster")

	// ---- 8b. RayCluster mTLS Controller（Feature Gated）----
	// 职责：为启用了 TLS 的 RayCluster 自动创建 cert-manager Certificate/Issuer 资源
	// 前提条件：RayClusterMTLS Feature Gate 已开启 且 cert-manager 已安装
	if features.Enabled(features.RayClusterMTLS) {
		if certManagerAvailable {
			exitOnError(ray.NewRayClusterMTLSController(mgr).SetupWithManager(mgr),
				"unable to create controller", "controller", "RayClusterMTLS")
		} else {
			setupLog.Info("cert-manager API not found; mTLS controller disabled (RayClusters with tlsOptions and no CertificateSecretName will not get auto-generated certs)")
		}
	} else {
		setupLog.Info("RayClusterMTLS feature gate is disabled, skipping mTLS controller setup")
	}

	// ---- 8c. RayService Controller ----
	// 职责：管理 RayService CR，部署和升级 Ray Serve 应用
	//       内部会创建/管理 RayCluster，并处理流量切换（蓝绿/灰度升级）
	exitOnError(ray.NewRayServiceReconciler(ctx, mgr, config).SetupWithManager(mgr, config.ReconcileConcurrency),
		"unable to create controller", "controller", "RayService")

	// ---- 8d. RayJob Controller ----
	// 职责：管理 RayJob CR，提交一次性 Ray 任务
	//       会创建/复用 RayCluster，并通过 K8s Job 或 Sidecar 方式提交任务
	rayJobOptions := ray.RayJobReconcilerOptions{
		RayJobMetricsManager:  rayJobMetricsManager,  // Prometheus 指标管理器
		BatchSchedulerManager: batchSchedulerManager,  // 批量调度器管理器
	}
	exitOnError(ray.NewRayJobReconciler(ctx, mgr, rayJobOptions, config).SetupWithManager(mgr, config.ReconcileConcurrency),
		"unable to create controller", "controller", "RayJob")

	// ---- 8e. Webhook 注册（Admission Webhook） ----
	// Webhook 拦截 K8s API Server 对 CRD 资源的 Create/Update 请求：
	//   - Defaulting Webhook: 为未填写的字段设置默认值
	//   - Validating Webhook: 校验字段合法性，不合法则拒绝请求
	// 通过环境变量 ENABLE_WEBHOOKS 控制是否启用
	if os.Getenv("ENABLE_WEBHOOKS") == "true" {
		exitOnError(webhooks.SetupRayClusterWebhookWithManager(mgr),
			"unable to create webhook", "webhook", "RayCluster")
		exitOnError(webhooks.SetupRayJobWebhookWithManager(mgr),
			"unable to create webhook", "webhook", "RayJob")
		exitOnError(webhooks.SetupRayServiceWebhookWithManager(mgr),
			"unable to create webhook", "webhook", "RayService")
	}

	// ---- 8f. RayCronJob Controller（Feature Gated）----
	// 职责：按 Cron 表达式定时触发 RayJob 的创建（类似 K8s CronJob 之于 Job）
	if features.Enabled(features.RayCronJob) {
		setupLog.Info("RayCronJob feature gate is enabled, starting RayCronJob controller")
		exitOnError(ray.NewRayCronJobReconciler(mgr).SetupWithManager(mgr, config.ReconcileConcurrency),
			"unable to create controller", "controller", "RayCronJob")
	} else {
		setupLog.Info("RayCronJob feature gate is disabled, skipping RayCronJob controller setup")
	}

	// ---- 8g. NetworkPolicy Controller（Feature Gated）----
	// 职责：为 RayCluster 自动创建 NetworkPolicy 资源，限制 Pod 间的网络访问
	if features.Enabled(features.RayClusterNetworkPolicy) {
		setupLog.Info("RayClusterNetworkPolicy feature gate is enabled, starting NetworkPolicy controller")
		networkPolicyController, err := ray.NewNetworkPolicyController(mgr)
		exitOnError(err, "unable to create controller", "controller", "NetworkPolicy")
		exitOnError(networkPolicyController.SetupWithManager(mgr, config.ReconcileConcurrency),
			"unable to setup controller", "controller", "NetworkPolicy")
	} else {
		setupLog.Info("RayClusterNetworkPolicy feature gate is disabled, skipping NetworkPolicy controller setup")
	}

	// +kubebuilder:scaffold:builder

	// ====================================================================
	// 第九阶段：注册健康检查端点并启动 Manager
	// ====================================================================
	// 注册 /healthz 端点：K8s 的 Liveness Probe 会定期访问，返回 200 表示 Operator 进程存活
	exitOnError(mgr.AddHealthzCheck("healthz", healthz.Ping), "unable to set up health check")
	// 注册 /readyz 端点：K8s 的 Readiness Probe 会定期访问，返回 200 表示 Operator 准备好接收请求
	exitOnError(mgr.AddReadyzCheck("readyz", healthz.Ping), "unable to set up ready check")

	// 🚀 启动 Manager —— 这是一个阻塞调用，Operator 从此刻开始正式运行
	// Manager 内部会：
	//   1. 启动所有已注册 Controller 的 Informer，执行 List & Watch
	//   2. 等待所有 Informer 缓存同步完成（Cache Sync）
	//   3. 启动 Reconcile Worker，开始处理事件队列中的 Reconcile 请求
	//   4. 启动 Webhook Server（如果注册了 Webhook）
	//   5. 启动 Leader 选举（如果启用了）
	//   6. 收到 ctx 取消信号（SIGTERM）时，优雅关闭所有组件
	setupLog.Info("starting manager")
	exitOnError(mgr.Start(ctx), "problem running manager")
}

// ========================================================================
// 辅助函数
// ========================================================================

// certManagerAPIAvailable 检查集群中是否安装了 cert-manager（通过 Discovery API 探测）
// 返回 true 表示 cert-manager.io/v1 API 组可用
// certManagerAPIAvailable returns true if the cert-manager.io/v1 API (Certificate, Issuer) is
// available in the cluster. Used to avoid registering the mTLS controller when cert-manager
// is not installed, which would cause manager startup to time out waiting for the Certificate cache to sync.
func certManagerAPIAvailable(restConfig *rest.Config) bool {
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(restConfig)
	if err != nil || discoveryClient == nil {
		return false
	}
	_, resources, err := discoveryClient.ServerGroupsAndResources()
	if err != nil {
		return false
	}
	for _, r := range resources {
		if r.GroupVersion == "cert-manager.io/v1" {
			return true
		}
	}
	return false
}

// exitOnError 是一个便捷的错误处理函数：如果 err 不为 nil，打印错误日志并终止进程
// 用于启动阶段的"fail-fast"策略——任何初始化错误都应立即退出，而不是带病运行
func exitOnError(err error, msg string, keysAndValues ...any) {
	if err != nil {
		setupLog.Error(err, msg, keysAndValues...)
		os.Exit(1)
	}
}

// decodeConfig 使用 K8s 的序列化框架将配置文件（YAML/JSON）反序列化为 Configuration 类型
// 内部流程：configData ([]byte) → UniversalDecoder → Configuration 结构体 → 填充默认值
// decodeConfig decodes raw config data and returns the Configuration type.
func decodeConfig(configData []byte, scheme *runtime.Scheme) (configapi.Configuration, error) {
	cfg := configapi.Configuration{}
	codecs := serializer.NewCodecFactory(scheme)

	if err := runtime.DecodeInto(codecs.UniversalDecoder(), configData, &cfg); err != nil {
		return cfg, err
	}

	// 调用 scheme.Default 为未填写的字段填充默认值
	scheme.Default(&cfg)
	return cfg, nil
}

// newLogEncoder 根据编码类型（'json' 或 'console'）创建对应的 zap 日志编码器
// json 格式适合机器解析（如 ELK/Loki），console 格式适合人眼阅读
// newLogEncoder returns a zapcore.Encoder based on the encoder type ('json' or 'console')
func newLogEncoder(encoderType string) (zapcore.Encoder, error) {
	pe := zap.NewProductionEncoderConfig()
	pe.EncodeTime = zapcore.ISO8601TimeEncoder

	if encoderType == "json" || encoderType == "" {
		return zapcore.NewJSONEncoder(pe), nil
	}
	if encoderType == "console" {
		return zapcore.NewConsoleEncoder(pe), nil
	}

	return nil, fmt.Errorf("invalid encoder %q (must be 'json' or 'console')", encoderType)
}

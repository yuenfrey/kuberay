# KubeRay Architecture & Data Models

This document outlines the core data structures, Custom Resource Definitions (CRDs), and controller architecture of KubeRay, including UML class diagrams and component relationships.

---

## 1. System Overview

KubeRay is a Kubernetes operator designed to manage the lifecycle of Ray applications and clusters on Kubernetes.

```mermaid
graph TD
    User["Kubernetes User / CI / CD"] -->|kubectl apply| APIServer["Kubernetes API Server"]
    APIServer -->|Watch Events| RayOperator["KubeRay Operator"]

    subgraph "Custom Resources (CRDs)"
        RC["RayCluster"]
        RJ["RayJob"]
        RS["RayService"]
    end

    RayOperator -->|Reconciles| RC
    RayOperator -->|Reconciles| RJ
    RayOperator -->|Reconciles| RS

    subgraph "Managed Kubernetes Workloads"
        HPod["Ray Head Pod"]
        WPods["Ray Worker Pods"]
        HSvc["Head Service (Dashboard/Client/GCS)"]
        HLSvc["Headless Service"]
        SSvc["Serve Service"]
        Ing["Ingress"]
    end

    RC -->|Manages| HPod
    RC -->|Manages| WPods
    RC -->|Manages| HSvc
    RC -->|Manages| HLSvc
    RC -->|Manages| SSvc
    RC -->|Manages| Ing
    RJ -->|Controls & Submits To| RC
    RS -->|Blue-Green Deployment Over| RC
```

---

## 2. API Data Model & UML Class Diagram

The following diagram illustrates the relationship between the primary Custom Resources (`RayCluster`, `RayJob`, `RayService`) and their underlying `Spec` and `Status` definitions.

```mermaid
classDiagram
    direction TB

    %% ======================= RayCluster CRD =======================
    class RayCluster {
        +TypeMeta
        +ObjectMeta
        +RayClusterSpec Spec
        +RayClusterStatus Status
    }

    class RayClusterSpec {
        +string RayVersion
        +HeadGroupSpec HeadGroupSpec
        +[]WorkerGroupSpec WorkerGroupSpecs
        +AutoscalerOptions AutoscalerOptions
        +GcsFaultToleranceOptions GcsFaultToleranceOptions
        +AuthOptions AuthOptions
        +UpgradeStrategy UpgradeStrategy
        +bool Suspend
    }

    class HeadGroupSpec {
        +string RayStartParams
        +PodTemplateSpec Template
        +Service CustomHeadService
        +HeadGroupService Service
        +bool EnableIngress
    }

    class WorkerGroupSpec {
        +string GroupName
        +int32 Replicas
        +int32 MinReplicas
        +int32 MaxReplicas
        +string RayStartParams
        +PodTemplateSpec Template
        +ScaleStrategy ScaleStrategy
    }

    class RayClusterStatus {
        +RayClusterState State
        +int32 DesiredWorkerReplicas
        +int32 AvailableWorkerReplicas
        +int32 MinWorkerReplicas
        +int32 MaxWorkerReplicas
        +[]Condition Conditions
        +map~string,string~ Endpoints
        +HeadInfo HeadInfo
    }

    RayCluster *-- RayClusterSpec : contains
    RayCluster *-- RayClusterStatus : contains
    RayClusterSpec *-- HeadGroupSpec : contains (1)
    RayClusterSpec *-- WorkerGroupSpec : contains (0..*)

    %% ======================= RayJob CRD =======================
    class RayJob {
        +TypeMeta
        +ObjectMeta
        +RayJobSpec Spec
        +RayJobStatus Status
    }

    class RayJobSpec {
        +string Entrypoint
        +RayJobDeploymentMode DeploymentMode
        +RayClusterSpec RayClusterSpec
        +string ClusterSelector
        +int32 ActiveDeadlineSeconds
        +int32 BackoffLimit
        +bool ShutdownAfterJobFinishes
    }

    class RayJobStatus {
        +JobStatus JobStatus
        +JobDeploymentStatus JobDeploymentStatus
        +string RayJobId
        +string RayClusterName
        +[]Condition Conditions
    }

    RayJob *-- RayJobSpec : contains
    RayJob *-- RayJobStatus : contains
    RayJobSpec o-- RayClusterSpec : embeds or references (0..1)
    RayJobStatus ..> RayCluster : references

    %% ======================= RayService CRD =======================
    class RayService {
        +TypeMeta
        +ObjectMeta
        +RayServiceSpec Spec
        +RayServiceStatus Status
    }

    class RayServiceSpec {
        +RayClusterSpec RayClusterSpec
        +ServeConfigV2 ServeConfigV2
        +UpgradeStrategy UpgradeStrategy
    }

    class RayServiceStatus {
        +RayClusterStatus ActiveClusterStatus
        +RayClusterStatus PendingClusterStatus
        +ServiceStatus ServiceStatus
        +[]Condition Conditions
    }

    RayService *-- RayServiceSpec : contains
    RayService *-- RayServiceStatus : contains
    RayServiceSpec *-- RayClusterSpec : embeds (manages Blue-Green)
    RayServiceStatus ..> RayClusterStatus : tracks Active/Pending
```

---

## 3. Controller Architecture & Reconcilers

KubeRay is built on `controller-runtime`. Controllers embed the `client.Client` interface to interact with the Kubernetes API server and Informer caches.

```mermaid
classDiagram
    direction TB

    class Reconciler {
        <<interface>>
        +Reconcile(Context, Request) (Result, error)
    }

    class Client {
        <<interface>>
        +Get(ctx, key, obj) error
        +List(ctx, list, opts) error
        +Create(ctx, obj) error
        +Update(ctx, obj) error
        +Delete(ctx, obj) error
    }

    class RayClusterReconciler {
        +Client (Embedded)
        +Scheme *Scheme
        +EventRecorder Recorder
        +RayClusterScaleExpectation rayClusterScaleExpectation
        +RayClusterReconcilerOptions options
        +Reconcile(ctx, request) (Result, error)
        -rayClusterReconcile(ctx, instance) (Result, error)
        -reconcilePods(ctx, instance) error
        -reconcileHeadService(ctx, instance) error
        -reconcileHeadlessService(ctx, instance) error
        -reconcileServeService(ctx, instance) error
        -reconcileIngress(ctx, instance) error
        -calculateStatus(ctx, instance, err)
    }

    class RayJobReconciler {
        +Client (Embedded)
        +Scheme *Scheme
        +EventRecorder Recorder
        +Reconcile(ctx, request) (Result, error)
    }

    class RayServiceReconciler {
        +Client (Embedded)
        +Scheme *Scheme
        +EventRecorder Recorder
        +Reconcile(ctx, request) (Result, error)
    }

    Reconciler <|.. RayClusterReconciler : implements
    Reconciler <|.. RayJobReconciler : implements
    Reconciler <|.. RayServiceReconciler : implements

    RayClusterReconciler *-- Client : embeds
    RayJobReconciler *-- Client : embeds
    RayServiceReconciler *-- Client : embeds

    RayClusterReconciler ..> RayCluster : reconciles & mutates Pods/Services
    RayJobReconciler ..> RayJob : reconciles & controls RayCluster/K8s Job
    RayServiceReconciler ..> RayService : reconciles & manages Blue-Green RayClusters
```

---

## 4. RayCluster Reconcile Control Flow

When a `RayCluster` event is received, `RayClusterReconciler.Reconcile` triggers the reconciliation pipeline:

```mermaid
flowchart TD
    A["1. Reconcile Entrypoint<br/>r.Get(ctx, req, instance)"] --> B{"Object Found?"}
    B -- No (NotFound) --> C["Clean up expectations & Prometheus metrics"]
    B -- Yes --> D["2. Validation & Defaults<br/>(Spec, Metadata, TLS, Upgrades)"]
    D --> E["3. Finalizer & GCS Fault Tolerance<br/>(Redis/RocksDB cleanup)"]
    E --> F["4. Subresource Reconcile Pipeline<br/>(reconcileFuncs)"]

    subgraph "Subresource Reconcile Pipeline"
        F1["reconcileAutoscalerRBAC"]
        F2["reconcileIngress"]
        F3["reconcileAuthSecret"]
        F4["reconcileHeadService & HeadlessService"]
        F5["reconcileServeService"]
        F6["reconcileGCSStoragePVC"]
        F7["reconcilePods (Head & Worker Pods)"]
        F1 --> F2 --> F3 --> F4 --> F5 --> F6 --> F7
    end

    F --> G["5. calculateStatus & updateRayClusterStatus"]
    G --> H["6. Periodic Requeue (e.g. 30s)"]
```

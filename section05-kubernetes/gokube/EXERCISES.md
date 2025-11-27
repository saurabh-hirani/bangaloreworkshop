## GoKube Workshop Exercises

Every exercise replaces a small piece of production code with `TODO(student)` stubs.  
Fill in the implementation and run the scoped package tests to verify your solution.

> Run commands from `section05-kubernetes/gokube`.
>
> Before starting, verify Docker + Go tooling with:
> ```
> cd section05-kubernetes/gokube
> go test ./pkg/kubelet -run PodStatus
> ```

---

### Exercise 1: Node Registration
- **Files:** `pkg/registry/node_registry.go`
- **TODO:** Implement `NodeRegistry.CreateNode` (dedupe, validate, persist).
- **Test:** `go test ./pkg/api/handlers -run Node`

Focus on:
1. Generating the etcd key using `nodePrefix`.
2. Returning `ErrNodeAlreadyExists` for duplicates.
3. Validating `node.Validate()` and mapping failures to `ErrNodeInvalid`.
4. Persisting via `storage.Create`.

---

### Demo: Kubelet Pod Status
- **Files:** `pkg/kubelet/kubelet.go`
- **Demo only:** Walk through `determinePodStatus` helpers; no code edits required.
- **Test:** `go test ./pkg/kubelet -run PodStatus`

Use this demo to explain how the kubelet aggregates container states. Run the test and highlight how different container outcomes map to pod phases.

---

### Exercise 2: ReplicaSet Reconciliation
- **Files:** `pkg/controller/replica_set_controller.go`
- **TODO:** Implement `Reconcile` and `getPodsForReplicaSet`.
- **Test:** `go test ./pkg/controller -run ReplicaSet`

Expected behavior:
1. Load the current ReplicaSet and its pods.
2. Compare desired replicas vs active pods.
3. Create pods from the template when scaling up (update status).
4. Optionally handle scale-down, but always keep status accurate.

---

### Exercise 3: Scheduler Loop
- **Files:** `pkg/scheduler/scheduler.go`
- **TODO:** Implement `schedulePendingPods`.
- **Test:** `go test ./pkg/scheduler`

Requirements:
1. List pending pods.
2. List nodes (error when none available).
3. Assign each pending pod to a node, set `PodScheduled`, persist via registry.

---

Happy hacking! Each exercise mirrors a real Kubernetes subsystem—finish them in order to see how kubernes works.


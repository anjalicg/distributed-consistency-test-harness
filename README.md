# distributed-consistency-test-harness
A pluggable Python/Pytest fault-injection and invariant-verification harness for testing strong consistency in distributed systems.

## Introduction
distributed-consistency-test-harness is a SUT-agnostic verification framework built to validate safety, monotonicity, and bounded recovery under real network failures. It combines kernel-level fault injection (iptables asymmetric partitions and tc netem packet loss) with a deterministic, history-based invariant oracle and automated failure triage. Shipped with a 3-node etcd cluster as the reference System Under Test, its adapter interface can be swapped to verify any strongly consistent distributed store.


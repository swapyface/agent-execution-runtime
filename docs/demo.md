# Demonstration

Run the offline agent demo

```text
python -m agent_runtime.demo
Observed: succeeded; 2 steps; Result: 42
Reference: 300 verified HTTP runs
```

[MP4 walkthrough](demo.mp4) · [Measured source](../benchmarks/serving-reference.json). 100 runs per case; loopback SQLite workload, lower is better.

Reference local SQLite runtime; no distributed guarantee or hardened Internet service.

Silent, edited text walkthrough; not a continuous screen capture. Training walkthroughs use committed reports rather than rerunning PyTorch in the current environment.

# mlx-router

A sticky, OpenAI/Anthropic-compatible router for mlx-serve backends, with a live web dashboard and an optional 128x64 pixel display that can mirror to a pixoticker or any ESP32 panel that takes raw RGB frames.

Python 3.9+, standard library only.

```
python3 -m mlx_router -c router.json
```

- Config reference and HTTP surface → [docs/plan.md](docs/plan.md)
- Example config → [examples/router.json](examples/router.json)

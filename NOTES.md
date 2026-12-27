# Notes

Team: Alexandr Lyudinin

**How to run my image:**

After the GitHub Actions run for a commit passes, pull its image by replacing `<full-commit-sha>` with the SHA shown on that run:

```bash
docker pull ghcr.io/allyud/cdc-lab2:<full-commit-sha>
IMAGE=ghcr.io/allyud/cdc-lab2:<full-commit-sha> docker compose up -d
```

The API is available on ports 8001, 8002, and 8003. Stop the cluster with `docker compose down`.


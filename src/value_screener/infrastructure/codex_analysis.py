"""Private, bounded Codex CLI invocation using the service user's existing login."""
from __future__ import annotations

import json
import os
import signal
from pathlib import Path
import subprocess
import tempfile


def _strict_schema(value):
    if isinstance(value, list):
        return [_strict_schema(item) for item in value]
    if not isinstance(value, dict):
        return value
    result = {key: _strict_schema(item) for key, item in value.items()}
    if "properties" in result:
        result["additionalProperties"] = False
        result["required"] = list(result["properties"])
    return result


def invoke_codex(*, command: str, model: str, timeout: float, prompt: str, schema: dict) -> dict:
    # No project instructions, configured MCPs or shell tools are needed to explain supplied data.
    with tempfile.TemporaryDirectory(prefix="stock-analysis-") as directory:
        root = Path(directory)
        schema_path = root / "schema.json"
        output_path = root / "result.json"
        schema = _strict_schema(schema)
        schema_path.write_text(json.dumps(schema), encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if k in {
            "HOME", "PATH", "USER", "LANG", "CODEX_HOME", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY",
        }}
        process = subprocess.Popen(
            [command, "exec", "--ignore-user-config", "--ephemeral", "--skip-git-repo-check",
             "--sandbox", "read-only", "-C", directory, "--model", model,
             "-c", "features.shell_tool=false", "-c", 'web_search="disabled"',
             "-c", "project_doc_max_bytes=0", "--output-schema", str(schema_path),
             "--output-last-message", str(output_path), "-"],
            text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=env, start_new_session=True,
        )
        try:
            process.communicate(input=prompt, timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            raise
        if process.returncode != 0:
            raise RuntimeError("Codex 调用失败，请检查服务账号的登录、模型权限和额度")
        return json.loads(output_path.read_text(encoding="utf-8"))

"""Run local refactor gates and retain authoritative exit codes/output.

Requires an isolated TEST_REDIS_URL. Does not start Kafka, RTSP, GPU or cloud jobs.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT/'docs/verification/refactor-v4-local-results.json'


def main():
    if not os.environ.get('TEST_REDIS_URL'):
        raise SystemExit('TEST_REDIS_URL is required for real Redis verification')
    python = sys.executable
    scopes = [ROOT.parent/'Violence-Urban-Safety-UI/frontend', ROOT/'Violence-Urban-Safety-UI/frontend']
    checks = [('python-tests', ROOT, [python, '-m', 'pytest', 'scripts/serving/tests', 'scripts/transform/tests',
              'scripts/chatbot/tests', '../buildAPI/serverBuildAPI/tests', '-q']),
              ('python-compile', ROOT, [python, '-m', 'compileall', '-q', 'scripts/serving', 'scripts/security',
               'scripts/transform', 'scripts/chatbot', '../buildAPI/serverBuildAPI']),
              ('kafka-script-syntax', ROOT, ['bash', '-n', 'scripts/setup/create-topics.sh']),
              ('serving-compose', ROOT, ['docker', 'compose', '-f', 'deploy/docker-compose.serving.yml',
               'config', '--no-env-resolution', '--quiet']),
              ('legacy-compose', ROOT, ['docker', 'compose', '-f', 'docker/docker-compose.yml',
               'config', '--no-env-resolution', '--quiet'])]
    for i, scope in enumerate(scopes):
        checks += [(f'web-{i}-lint-new-code', scope, ['./node_modules/.bin/eslint', '--max-warnings', '0',
                    'src/App.jsx', 'src/main.jsx', 'src/auth/Auth.jsx', 'src/auth/context.js',
                    'src/auth/session.js', 'src/pages/Monitor.jsx', 'src/routers/router.jsx']),
                   (f'web-{i}-build', scope, ['npm', 'run', 'build'])]
    results = []
    for label, cwd, command in checks:
        started = datetime.now(timezone.utc).isoformat()
        result = subprocess.run(command, cwd=cwd, capture_output=True, text=True, timeout=300)
        results.append({'check': label, 'cwd': str(cwd.relative_to(ROOT.parent)), 'command': command,
                        'started_at': started, 'exit_code': result.returncode,
                        'stdout': result.stdout, 'stderr': result.stderr})
        print(label, 'PASS' if result.returncode == 0 else 'FAIL', flush=True)
    OUTPUT.write_text(json.dumps({'scope': 'Local tests/build only; not real RTSP/Kafka/Flink E2E',
        'checks': results}, indent=2) + '\n')
    raise SystemExit(0 if all(r['exit_code'] == 0 for r in results) else 1)


if __name__ == '__main__':
    main()

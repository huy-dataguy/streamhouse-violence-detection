"""Inventory runtime source without importing GPU/LLM modules or reading secrets."""
import ast
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = ROOT.parent
SCOPES = [ROOT/'scripts', ROOT/'docker', ROOT/'deploy', ROOT/'config',
          WORKSPACE/'buildAPI', WORKSPACE/'Violence-Urban-Safety-UI',
          ROOT/'Violence-Urban-Safety-UI', WORKSPACE/'vastVidStream/buildAPI',
          WORKSPACE/'vastVidStream/serverBuildAPI', WORKSPACE/'vastVidStream/bboxAPI']
EXCLUDED = {'.git', 'node_modules', 'dist', '__pycache__', '.venv', 'weights', 'data', 'test-results'}
EXTENSIONS = {'.py', '.js', '.jsx', '.ts', '.tsx', '.sql', '.yml', '.yaml', '.sh'}


def inventory():
    records = []
    for scope in SCOPES:
        for path in sorted(scope.rglob('*')):
            if not path.is_file() or path.is_symlink() or any(p in EXCLUDED for p in path.relative_to(scope).parts):
                continue
            if path.suffix not in EXTENSIONS and not path.name.startswith('Dockerfile'):
                continue
            body = path.read_bytes()
            record = {'path': str(path.relative_to(WORKSPACE)), 'lines': len(body.splitlines()),
                      'sha256': hashlib.sha256(body).hexdigest()}
            if path.suffix == '.py':
                try:
                    tree = ast.parse(body)
                    record['definitions'] = [n.name for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))]
                except SyntaxError as error:
                    record['parse_error'] = str(error)
            records.append(record)
    return records


if __name__ == '__main__':
    records = inventory()
    output = ROOT/'docs/verification/runtime-inventory.json'
    output.write_text(json.dumps({'method': 'Static source inventory; not a claim of line-by-line semantic review',
        'excluded': 'Archived projects, training/research/model binaries, dependencies, secrets', 'files': records}, indent=2) + '\n')
    print(f'{len(records)} runtime/config files; {sum(r["lines"] for r in records)} lines; {sum("parse_error" in r for r in records)} Python parse errors')

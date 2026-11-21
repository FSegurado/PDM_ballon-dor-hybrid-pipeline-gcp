"""Confere se a API reproduz o ML.PREDICT do BigQuery na amostra de referência exportada.

Uso:  python api/validate.py https://URL-DA-API      (usa o token do gcloud)

O bucket vem da própria API (/model mostra o artefato do Vertex AI): nada de projeto ou bucket fixo.
"""
import glob, json, subprocess, sys, tempfile, urllib.request

base = sys.argv[1].rstrip("/")
token = subprocess.run(["gcloud", "config", "config-helper", "--force-auth-refresh", "--format=value(credential.id_token)"], capture_output=True, text=True).stdout.strip()


def call(path, body=None):
    req = urllib.request.Request(base + path, data=None if body is None else json.dumps(body).encode(),
                                 method="GET" if body is None else "POST",
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    return json.load(urllib.request.urlopen(req))


# .../v1/model/ -> .../v1/preprocessing/ (mesma regra do api/main.py)
prep_uri = call("/model")["registro_vertex"]["artifact_uri"].rstrip("/").rsplit("/", 1)[0] + "/preprocessing/"
tmp = tempfile.mkdtemp()
subprocess.run(["gcloud", "storage", "cp", prep_uri + "reference_*.json", tmp, "-q"], check=True)
refs = [json.loads(l) for p in glob.glob(f"{tmp}/reference_*.json") for l in open(p) if l.strip()]
inst = [{k: v for k, v in r.items() if k not in ("player", "club_main", "predicted_ballon_dor_score")} for r in refs]
for i in inst:
    i["season"] = int(i["season"])
out = call("/predict", {"instances": inst})["predicoes"]
diffs = [abs(o["predicted_ballon_dor_score"] - r["predicted_ballon_dor_score"]) for o, r in zip(out, refs)]
print(f"{len(refs)} jogadores | maior diferença API x ML.PREDICT = {max(diffs):.6f}")
for o, r in sorted(zip(out, refs), key=lambda x: -x[1]["predicted_ballon_dor_score"])[:5]:
    print(f"  {r['season']} {r['player']:<25} BQ={r['predicted_ballon_dor_score']:.4f}  API={o['predicted_ballon_dor_score']:.4f}")
sys.exit(0 if max(diffs) < 1e-3 else 1)

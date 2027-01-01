"""Build the exact same dashboard payload offline from accepted CSV inputs."""
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ["MODELING_WARM_ON_BOOT"] = "0"
from app import app, modeling_data_signature, MODELING_SNAPSHOT_FILE

def main():
    signature = modeling_data_signature()
    with app.test_client() as client:
        response = client.get('/api/energy/modeling?refresh=1')
        if response.status_code != 200:
            raise RuntimeError(f"Brent model build failed: {response.get_json()}")
        payload = response.get_json()
    if modeling_data_signature() != signature:
        raise RuntimeError("Model inputs changed during training; preserve previous snapshot")
    if not payload.get('current_signal') or not payload.get('walk_forward',{}).get('actual'):
        raise RuntimeError("Model payload incomplete")
    output = MODELING_SNAPSHOT_FILE
    temp = output.with_suffix('.json.tmp')
    temp.write_text(json.dumps({"signature":signature,"payload":payload},allow_nan=False),encoding='utf-8')
    temp.replace(output)
    print(f"Validated {payload['target_summary']['observations']} historical observations; forecast as of {payload['current_signal']['as_of_date']}")

if __name__ == '__main__':
    main()

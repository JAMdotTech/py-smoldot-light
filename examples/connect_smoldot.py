from time import sleep

from py_smoldot_light import SmoldotClient

client = SmoldotClient()

# Load a chain spec JSON string (Polkadot, Kusama, or a local chain).
with open("../chains/polkadot.json", "r", encoding="utf-8") as f:
    chain_spec = f.read()

chain_id = client.add_chain(chain_spec)

# Send a JSON-RPC request.
client.json_rpc_request(chain_id, '{"id":1,"jsonrpc":"2.0","method":"system_name","params":[]}')

# Drain any available responses (non-blocking).
sleep(1)
responses = client.drain_responses(chain_id, max=10)
for msg in responses:
    print(msg)

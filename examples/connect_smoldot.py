from time import sleep
from py_smoldot_light import SmoldotClient

# def on_response(msg: str):
#     print("RPC:", msg)

# client = SmoldotClient(response_callback=on_response)

client = SmoldotClient()

# Load a chain spec JSON string (Polkadot, Kusama, or a local chain).
with open("../chains/polkadot.json", "r", encoding="utf-8") as f:
    chain_spec = f.read()

chain_id = client.add_chain(chain_spec)

# Send a JSON-RPC request.
client.json_rpc_request(chain_id, '{"id":1,"jsonrpc":"2.0","method":"chain_subscribeNewHeads","params":[]}')
client.json_rpc_request(chain_id, '{"id":2,"jsonrpc":"2.0","method":"chain_subscribeFinalizedHeads","params":[]}')
client.json_rpc_request(chain_id, '{"id":3,"jsonrpc":"2.0","method":"system_chain","params":[]}')

while True:
    # Drain any available responses (non-blocking).
    responses = client.drain_responses(chain_id, max=10)
    for msg in responses:
        print(msg)
    sleep(.5)


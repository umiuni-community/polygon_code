from polygon import WebSocketClient
from polygon.websocket.models import WebSocketMessage, Feed, Market
from typing import List

client = WebSocketClient(
    api_key="dxfvb0LSAGQxvPpTs5jlXT8Ou81k9pHc",
    feed=Feed.RealTime,
    market=Market.Stocks
)

# aggregates (per second)
# client.subscribe("A.*") # all tickers
# client.subscribe("A.AAPL") # single ticker
client.subscribe("A.AAPL", "AM.MSFT") # multiple tickers

def handle_msg(msgs: List[WebSocketMessage]):
    for m in msgs:
        print(m)

# print messages
client.run(handle_msg)


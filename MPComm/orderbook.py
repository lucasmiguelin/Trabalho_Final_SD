"""Livro de ofertas (matching engine) deterministico, usado como estado replicado.

Cada peer mantem uma replica de OrderBook e aplica os comandos recebidos por multicast.
Como o casamento segue prioridade preco-tempo, o resultado depende da ORDEM em que os
comandos sao aplicados: replicas so permanecem identicas se todas aplicarem a mesma sequencia.

Precos sao inteiros em centavos (2500 = R$ 25,00) para evitar erros de ponto flutuante.

Formato dos comandos (dict):
  {"op": "COMPRA" | "VENDA", "id": str, "user": str, "qty": int, "price": int}
  {"op": "COMPRA_MERCADO" | "VENDA_MERCADO", "id": str, "user": str, "qty": int}
  {"op": "CANCELA", "id": str, "user": str}
"""

import hashlib
import heapq
import json


def fmt_price(cents):
    return f"{cents // 100},{cents % 100:02d}"


def fmt_cmd(cmd):
    op = cmd["op"]
    if op in ("COMPRA", "VENDA"):
        return f"{op} {cmd['id']} {cmd['user']} {cmd['qty']} @ {fmt_price(cmd['price'])}"
    if op in ("COMPRA_MERCADO", "VENDA_MERCADO"):
        return f"{op} {cmd['id']} {cmd['user']} {cmd['qty']}"
    return f"{op} {cmd['id']} ({cmd['user']})"


class OrderBook:
    def __init__(self):
        self.bids = []  # heap de (-preco, chegada, id): maior preco primeiro, depois mais antiga
        self.asks = []  # heap de (preco, chegada, id): menor preco primeiro, depois mais antiga
        self.resting = {}  # id -> ordem ainda no livro {"id","side","user","qty","price"}
        self.trades = []  # (comprador, vendedor, qtd, preco, id_compra, id_venda)
        self.arrival = 0  # contador local de chegada: define a prioridade de tempo

    # ------------------------------------------------------------------ consultas
    def _best(self, heap):
        """Remove entradas obsoletas (canceladas/executadas) e retorna a melhor ordem."""
        while heap:
            oid = heap[0][2]
            order = self.resting.get(oid)
            if order is not None and order["qty"] > 0:
                return order
            heapq.heappop(heap)
        return None

    def snapshot(self):
        """Livro final em ordem de prioridade (para hash e exibicao)."""
        bids = sorted(
            (o for o in self.resting.values() if o["side"] == "C"),
            key=lambda o: (-o["price"], o["arrival"]),
        )
        asks = sorted(
            (o for o in self.resting.values() if o["side"] == "V"),
            key=lambda o: (o["price"], o["arrival"]),
        )
        strip = lambda o: [o["id"], o["user"], o["qty"], o["price"]]
        return {"compras": [strip(o) for o in bids], "vendas": [strip(o) for o in asks]}

    def check_invariants(self):
        """Invariantes de um livro de ofertas correto, verificados ao fim da rodada:
        - nenhuma ordem em repouso com quantidade <= 0;
        - livro nao cruzado: melhor compra < melhor venda (senao deveriam ter casado);
        - todo negocio tem quantidade e preco positivos."""
        if any(o["qty"] <= 0 for o in self.resting.values()):
            return False
        bids = [o["price"] for o in self.resting.values() if o["side"] == "C"]
        asks = [o["price"] for o in self.resting.values() if o["side"] == "V"]
        if bids and asks and max(bids) >= min(asks):
            return False
        return all(q > 0 and p > 0 for _, _, q, p, _, _ in self.trades)

    def state_hash(self):
        data = json.dumps({"trades": self.trades, "livro": self.snapshot()}, sort_keys=True)
        return hashlib.sha256(data.encode("utf-8")).hexdigest()

    # ------------------------------------------------------------------ comandos
    def apply(self, cmd):
        """Aplica um comando e retorna uma string de status."""
        op = cmd["op"]
        if op == "CANCELA":
            return self._cancel(cmd)
        side = "C" if op.startswith("COMPRA") else "V"
        price = cmd.get("price") if op in ("COMPRA", "VENDA") else None
        return self._submit(cmd["id"], cmd["user"], side, cmd["qty"], price)

    def _cancel(self, cmd):
        order = self.resting.get(cmd["id"])
        if order is None or order["user"] != cmd["user"]:
            return "CANCELAMENTO_FALHOU"
        del self.resting[cmd["id"]]  # remocao preguicosa do heap em _best
        return f"CANCELADA ({order['qty']} restantes)"

    def _submit(self, oid, user, side, qty, price):
        self.arrival += 1
        opposite = self.asks if side == "C" else self.bids
        remaining = qty
        n_trades = 0

        while remaining > 0:
            best = self._best(opposite)
            if best is None:
                break
            if price is not None:
                crosses = best["price"] <= price if side == "C" else best["price"] >= price
                if not crosses:
                    break
            q = min(remaining, best["qty"])
            # Negocio sai pelo preco da ordem que ja estava em repouso no livro
            if side == "C":
                self.trades.append((user, best["user"], q, best["price"], oid, best["id"]))
            else:
                self.trades.append((best["user"], user, q, best["price"], best["id"], oid))
            best["qty"] -= q
            remaining -= q
            n_trades += 1
            if best["qty"] == 0:
                del self.resting[best["id"]]

        if remaining > 0 and price is not None:
            order = {
                "id": oid, "side": side, "user": user,
                "qty": remaining, "price": price, "arrival": self.arrival,
            }
            self.resting[oid] = order
            heap = self.bids if side == "C" else self.asks
            key = -price if side == "C" else price
            heapq.heappush(heap, (key, self.arrival, oid))

        if remaining == 0:
            return f"EXECUTADA ({n_trades} negocio(s))"
        if n_trades == 0:
            return "NO_LIVRO" if price is not None else "SEM_CONTRAPARTE"
        if price is not None:
            return f"PARCIAL ({n_trades} negocio(s), {remaining} no livro)"
        return f"PARCIAL ({n_trades} negocio(s), {remaining} descartadas)"

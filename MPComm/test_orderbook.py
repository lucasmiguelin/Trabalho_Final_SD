"""Testes dos exemplos do relatorio: a mesma colecao de comandos em ordens diferentes
produz negocios diferentes. Executar com: python -m unittest test_orderbook -v"""

import unittest

from orderbook import OrderBook

VENDA_CARLOS = {"op": "VENDA", "id": "v1", "user": "carlos", "qty": 100, "price": 2500}


def run(cmds):
    book = OrderBook()
    results = [book.apply(c) for c in cmds]
    return book, results


class ExemplosDoRelatorio(unittest.TestCase):
    def test_compras_concorrentes(self):
        ana = {"op": "COMPRA", "id": "c1", "user": "ana", "qty": 100, "price": 2500}
        bia = {"op": "COMPRA", "id": "c2", "user": "bia", "qty": 100, "price": 2510}

        b1, _ = run([VENDA_CARLOS, ana, bia])
        b2, _ = run([VENDA_CARLOS, bia, ana])

        self.assertEqual(b1.trades, [("ana", "carlos", 100, 2500, "c1", "v1")])
        self.assertEqual(b2.trades, [("bia", "carlos", 100, 2500, "c2", "v1")])
        self.assertNotEqual(b1.state_hash(), b2.state_hash())

    def test_cancelamento_contra_execucao(self):
        cancela = {"op": "CANCELA", "id": "v1", "user": "carlos"}
        ana = {"op": "COMPRA", "id": "c1", "user": "ana", "qty": 100, "price": 2500}

        b1, r1 = run([VENDA_CARLOS, cancela, ana])
        b2, r2 = run([VENDA_CARLOS, ana, cancela])

        self.assertEqual(b1.trades, [])
        self.assertTrue(r1[1].startswith("CANCELADA"))
        self.assertEqual(len(b2.trades), 1)
        self.assertEqual(r2[2], "CANCELAMENTO_FALHOU")

    def test_execucao_parcial_em_cascata(self):
        ana = {"op": "COMPRA", "id": "c1", "user": "ana", "qty": 50, "price": 2500}
        bia = {"op": "COMPRA", "id": "c2", "user": "bia", "qty": 50, "price": 2400}
        davi = {"op": "VENDA_MERCADO", "id": "v2", "user": "davi", "qty": 80}
        cancela_ana = {"op": "CANCELA", "id": "c1", "user": "ana"}

        b1, _ = run([ana, bia, davi, cancela_ana])
        b2, _ = run([ana, bia, cancela_ana, davi])

        self.assertEqual(
            b1.trades,
            [("ana", "davi", 50, 2500, "c1", "v2"), ("bia", "davi", 30, 2400, "c2", "v2")],
        )
        self.assertEqual(b2.trades, [("bia", "davi", 50, 2400, "c2", "v2")])

    def test_mesma_ordem_mesmo_estado(self):
        cmds = [
            VENDA_CARLOS,
            {"op": "COMPRA", "id": "c1", "user": "ana", "qty": 30, "price": 2510},
            {"op": "VENDA", "id": "v2", "user": "edu", "qty": 40, "price": 2490},
            {"op": "COMPRA_MERCADO", "id": "c2", "user": "bia", "qty": 200},
        ]
        self.assertEqual(run(cmds)[0].state_hash(), run(cmds)[0].state_hash())


if __name__ == "__main__":
    unittest.main()

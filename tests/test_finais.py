import copy
import unittest

from scripts.build_netlify import check_final

FINAL = {
    "champion": "Ana",
    "winners": ["Bia", "Ana", "Ana", None],
    "decks": {"Ana": [["X"], ["Y"], ["X"], ["Y"]], "Bia": [["Y"], ["X"], ["Y"], ["X"]]},
}
SIDES, DECKS = {"Ana", "Bia", "Caio"}, {"X", "Y"}


class FinaisTests(unittest.TestCase):
    def errors(self, **changes):
        return check_final("online", {**copy.deepcopy(FINAL), **changes}, SIDES, DECKS)

    def test_valid_and_pending(self):
        self.assertEqual(self.errors(), [])
        self.assertEqual(check_final("online", None, SIDES, DECKS), [])

    def test_champion_must_have_most_wins(self):
        self.assertTrue(self.errors(champion="Bia"))
        self.assertTrue(self.errors(winners=["Bia", "Ana", None, None]))

    def test_unknown_names(self):
        self.assertTrue(self.errors(winners=["Caio", "Ana", "Ana", None]))
        self.assertTrue(self.errors(decks={**FINAL["decks"], "Zé": [["X"]] * 4}))
        self.assertTrue(self.errors(decks={**FINAL["decks"], "Bia": [["Nada"]] * 4}))

    def test_one_deck_entry_per_game(self):
        self.assertTrue(self.errors(decks={**FINAL["decks"], "Bia": [["X"]]}))


if __name__ == "__main__":
    unittest.main()

import json
import runpy
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
assistant = runpy.run_path(str(ROOT / "notebooks" / "02_assistant.py"))
ask = assistant["ask"]


class AssistantTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source = ROOT / "data" / "procedures_fictives.jsonl"
        documents = [json.loads(line) for line in source.read_text(encoding="utf-8").splitlines()]
        latest = {}
        for document in sorted(documents, key=lambda item: item["version"]):
            latest[document["procedure_id"]] = document
        cls.passages = [
            {**document, "source_id": f"{document['procedure_id']}@{document['version']}"}
            for document in latest.values() if document["status"] == "approved"
        ]
        questions = ROOT / "tests" / "questions_rag.json"
        cls.cases = json.loads(questions.read_text(encoding="utf-8"))

    def test_source_retrieval_and_abstention(self):
        for case in self.cases:
            with self.subTest(question=case["question"]):
                result = ask(case["question"], self.passages)
                if case["expected_source"] is None:
                    self.assertEqual(result["mode"], "abstention")
                    self.assertEqual(result["retrieved"], [])
                else:
                    self.assertEqual(result["mode"], "recherche")
                    self.assertEqual(result["retrieved"][0]["source_id"], case["expected_source"])

    def test_generated_answer_preserves_source_section(self):
        reply = {"answer": "Comparer le relevé au capteur voisin.", "sources": ["PROC-PRESSION@2"]}
        result = ask(self.cases[0]["question"], self.passages, lambda _: json.dumps(reply))
        self.assertEqual(result["mode"], "generation")
        self.assertEqual(result["sources"][0]["source_id"], "PROC-PRESSION@2")
        self.assertEqual(result["sources"][0]["section"], "Vérification d'une anomalie")

    def test_model_cannot_cite_an_archived_version(self):
        reply = {"answer": "Ouvrir un ticket.", "sources": ["PROC-PRESSION@1"]}
        with self.assertRaisesRegex(ValueError, "cit.*source absente"):
            ask(self.cases[0]["question"], self.passages, lambda _: json.dumps(reply))

    def test_missing_evidence_skips_the_model(self):
        def unexpected_model_call(_):
            self.fail("Le modèle ne doit pas être appelé sans passage pertinent.")

        result = ask(self.cases[-1]["question"], self.passages, unexpected_model_call)
        self.assertEqual(result["mode"], "abstention")


if __name__ == "__main__":
    unittest.main()

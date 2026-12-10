"""How a build status reads on an admin page (core/build_discipline/states.py)."""

from django.test import SimpleTestCase

from georiva.core.build_discipline.models import BuildDisciplinedModel
from georiva.core.build_discipline.states import BUILD_STATES, build_state

Status = BuildDisciplinedModel.Status


class BuildStateTests(SimpleTestCase):
    def test_every_status_reads_as_something(self):
        self.assertEqual(set(BUILD_STATES), set(Status))

    def test_each_is_keyed_and_labelled_by_its_status(self):
        for status in Status:
            with self.subTest(status=status):
                self.assertEqual(build_state(status).key, status.value)
                self.assertEqual(build_state(status.value).label, status.label)

    def test_colours_are_the_status_chips_own(self):
        colours = {state.color for state in BUILD_STATES.values()}
        self.assertLessEqual(colours, {"critical", "warning", "positive", "info", "grey"})

    def test_what_needs_a_person_ranks_first_and_ready_last(self):
        ranked = sorted(BUILD_STATES.values(), key=lambda state: state.rank)
        self.assertEqual(len({state.rank for state in ranked}), len(ranked))
        self.assertEqual(ranked[0].key, Status.FAILED)
        self.assertEqual(ranked[-1].key, Status.READY)

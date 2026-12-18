from georiva.processing.workflows.processes import Group, process


@process(label="Halve values", group=Group.ARITHMETIC)
def halve(data):
    """Divide every value by two."""
    return data / 2

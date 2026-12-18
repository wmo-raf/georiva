from georiva.processing.workflows.processes import Group, process


@process(label="Send the result", group=Group.AREAS, effects=("network",))
def send(data):
    """Post the result to another system."""

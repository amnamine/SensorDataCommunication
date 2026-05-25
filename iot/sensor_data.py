class SensorData:
    def __init__(
        self,
        capteurId: str = "",
        timestamp: int = 0,
        occupee: bool = False,
        temperature: float = 0.0,
    ):
        self.capteurId = capteurId
        self.timestamp = timestamp
        self.occupee = occupee
        self.temperature = temperature

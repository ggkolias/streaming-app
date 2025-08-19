from pydantic import BaseModel


class SensorInput(BaseModel):
	# timestamp in milliseconds since epoch
	sensorId: str
	value: float
	timestamp: int


class SensorOutput(BaseModel):
	sensorId: str
	windowStart: int
	windowEnd: int
	averageValue: float

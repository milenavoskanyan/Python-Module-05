import typing  # ha vor?
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass
    
    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        pass  # complete


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:


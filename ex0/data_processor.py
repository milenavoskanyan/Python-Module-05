from typing import Any
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    def __init__(self) -> None:
        self._data: list[str] = []
        self._rank: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        if self._data:
            rank = self._rank
            self._rank += 1
            return (rank, self._data.pop(0))
        else:
            return (-1, "No data available")


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return (
            isinstance(data, (int, float))
            or (
                isinstance(data, list)
                and all(isinstance(x, (int, float)) for x in data)
            )
        )

    def ingest(self, data: int | float | list[int | float]) -> None:
        if self.validate(data):
            if isinstance(data, (float, int)):
                data = [data]
            self._data.extend(str(num) for num in data)
        else:
            raise TypeError("Improper numeric data")


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return (
            isinstance(data, str)
            or
            isinstance(data, list)
            and all(isinstance(x, str) for x in data)
        )

    def ingest(self, data: str | list[str]) -> None:
        if self.validate(data):
            if isinstance(data, str):
                data = [data]
            self._data.extend(data)
        else:
            raise TypeError("Improper text data")


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return (
            isinstance(data, dict)
            and all(isinstance(k, str)
                    and isinstance(v, str) for k, v in data.items())
            or
            isinstance(data, list)
            and all(
                isinstance(x, dict)
                and all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in x.items()
                )
                for x in data
            )
        )

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if self.validate(data):
            if isinstance(data, dict):
                data = [data]
            self._data.extend(i["log_level"] + ":" +
                              i["log_message"] for i in data)
        else:
            raise TypeError("Improper dict data")


def main() -> None:
    print("=== Code Nexus - Data Processor ===\n")

    print("Testing Numeric Processor...")
    num = NumericProcessor()
    print(f"Trying to validate input '42': {num.validate(42)}")
    print(f"Trying to validate input 'Hello': {num.validate('Hello')}")
    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        num.ingest('foo')  # type: ignore
    except TypeError as error:
        print(f"Got exception: {error}")
    print("Processing data: [1, 2, 3, 4, 5]")
    num.ingest([1, 2, 3, 4, 5])
    print("Extracting 3 values...")
    for _ in range(3):
        output = num.output()
        print(f"Numeric value {output[0]}: {output[1]}")

    print()
    print("Testing Text Processor...")
    txt = TextProcessor()
    print(f"Trying to validate input '42': {txt.validate(42)}")
    print("Processing data: ['Hello', 'Nexus', 'World']")
    txt.ingest(['Hello', 'Nexus', 'World'])
    print("Extracting 1 value...")
    output = txt.output()
    print(f"Text value {output[0]}: {output[1]}")

    print()
    print("Testing Log Processor...")
    log = LogProcessor()
    print(f"Trying to validate input 'Hello': {log.validate('Hello')}")
    log_list = [{'log_level': 'NOTICE', 'log_message': 'Connection to server'},
                {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}]
    print(f"Processing data: {log_list}")
    log.ingest(log_list)
    print("Extracting 2 values...")
    for _ in range(2):
        output = log.output()
        print(f"Log entry {output[0]}: {output[1]}")


if __name__ == "__main__":
    main()

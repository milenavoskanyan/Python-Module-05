from typing import Any
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    def __init__(self) -> None:
        self._data: list[str] = []
        self._rank: int = 0
        self._processed: int = 0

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
            self._processed += len(data)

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
            self._processed += len(data)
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
            self._processed += len(data)
        else:
            raise TypeError("Improper dict data")


class DataStream:
    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for data in stream:
            for proc in self._processors:
                if proc.validate(data):
                    proc.ingest(data)
                    break
            else:
                print("DataStream error - Can't process element in stream: "
                      f"{data}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self._processors:
            print("No processor found, no data")
        else:
            for proc in self._processors:
                print(f"{proc.__class__.__name__}: "
                      f"total {proc._processed} items processed, "
                      f"remaining {len(proc._data)} on processor"
                      )


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")
    datastream = DataStream()
    print("Initialize Data Stream...")
    datastream.print_processors_stats()
    print()

    numeric = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    print("Registering Numeric Processor\n")
    datastream.register_processor(numeric)

    batch = ['Hello world',
             [3.14, -1, 2.71],
             [
                 {'log_level': 'WARNING',
                  'log_message': 'Telnet access! Use ssh instead'},
                 {'log_level': 'INFO', 'log_message': 'User wil is connected'}
             ],
             42,
             ['Hi', 'five']
             ]
    print(f"Send first batch of data on stream: {batch}")
    datastream.process_stream(batch)
    datastream.print_processors_stats()
    print()

    print("Registering other data processors")
    datastream.register_processor(text)
    datastream.register_processor(log)

    print("Send the same batch again")
    datastream.process_stream(batch)
    datastream.print_processors_stats()
    print()

    print("Consume some elements from the data processors: "
          "Numeric 3, Text 2, Log 1")

    numeric.output()
    numeric.output()
    numeric.output()
    text.output()
    text.output()
    log.output()

    datastream.print_processors_stats()


if __name__ == "__main__":
    main()

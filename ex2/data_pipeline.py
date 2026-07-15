# nominal typing - the object's idendity matters
# duck typing - only function's presence matters

# abstract class - inheritance based contract
# protocol class - behavior based contract
# protocol - unrelated classes that share same methods or vars
from typing import Any, Protocol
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


class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        pass


class CSV:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print(",".join(str(el) for el in data))


class JSON:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("{", end="")
        for i, el in enumerate(data):
            print(f'"item_{el[0]}": "{el[1]}"', end="")
            if i != len(data) - 1:
                print(",", end="")
        print("}")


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

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        print(f"{plugin.__class__.__name__} Output:")
        if not self._processors:
            print("No processor found, no data")
        for proc in self._processors:
            outputs: list[tuple[int, str]] = []
            for _ in range(nb):
                if not proc._data:
                    break
                outputs.append(proc.output())


def main() -> None:
    print("=== Code Nexus - Data Pipeline ===\n")
    datastream = DataStream()
    datastream.print_processors_stats()

    print("Registering Processors\n")

    num = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    datastream.register_processor(num)
    datastream.register_processor(text)
    datastream.register_processor(log)

    batch1 = ['Hello world',
              [3.14, -1, 2.71],
              [
                  {'log_level': 'WARNING',
                   'log_message': 'Telnet access! Use ssh instead'},
                  {'log_level': 'INFO', 'log_message': 'User wil is connected'}
              ],
              42,
              ['Hi', 'five']
              ]

    print(f"Send first batch of data on stream: {batch1}\n")

    datastream.print_processors_stats()

    print("Send 3 processed data from each processor to a CSV plugin:")

    csv = CSV()
    json = JSON()

    datastream.output_pipeline(3, csv)

    datastream.print_processors_stats()

    batch2 = [21, ['I love AI', 'LLMs are wonderful',
                   'Stay healthy'],
              [{'log_level': 'ERROR',
                             'log_message': '500 server crash'},
               {'log_level': 'NOTICE', 'log_message':
                'Certificateexpires in 10 days'}],
              [32, 42, 64, 84, 128, 168], 'World hello']

    print(f"Send another batch of data: {batch2}")

    datastream.process_stream(batch2)

    datastream.print_processors_stats()

    print("Send 5 processed data from each processor to a JSON plugin:")
    datastream.output_pipeline(5, json)

    datastream.print_processors_stats()


if __name__ == "__main__":
    main()

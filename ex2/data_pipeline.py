import abc
from typing import Protocol, List, Tuple, Any

class ExportPlugin(Protocol):
    """Protocol defining the constraint for all export plugins."""
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...

class CSVExport:
    """Duck-typed plugin for CSV Export."""
    def process_output(self, data: list[tuple[int, str]]) -> None:
        if not data:
            return
        print("CSV Output:")
        print(",".join(value for _, value in data))

class JSONExport:
    """Duck-typed plugin for JSON Export."""
    def process_output(self, data: list[tuple[int, str]]) -> None:
        if not data:
            return
        print("JSON Output:")
        parts = []
        for idx, value in data:
            safe_value = str(value).replace('"', '\\"')
            parts.append(f'"item_{idx}": "{safe_value}"')
        
        json_str = "{" + ", ".join(parts) + "}"
        print(json_str)


class DataProcessor(abc.ABC):
    def __init__(self) -> None:
        self.processed_count: int = 0
        self.queue: list[tuple[int, str]] = []
        
    @abc.abstractmethod
    def process(self, item: Any) -> bool:
        """Processes an item and adds to queue if applicable. Returns True if handled."""
        ...
        
    def output(self, nb: int) -> list[tuple[int, str]]:
        """Returns and consumes up to nb elements from the queue."""
        res = self.queue[:nb]
        self.queue = self.queue[nb:]
        return res

class NumericProcessor(DataProcessor):
    def process(self, item: Any) -> bool:
        if isinstance(item, (int, float)) and not isinstance(item, bool):
            self.queue.append((self.processed_count, str(item)))
            self.processed_count += 1
            return True
        return False

class TextProcessor(DataProcessor):
    def process(self, item: Any) -> bool:
        if isinstance(item, str):
            self.queue.append((self.processed_count, item))
            self.processed_count += 1
            return True
        return False

class LogProcessor(DataProcessor):
    def process(self, item: Any) -> bool:
        if isinstance(item, dict) and 'log_level' in item and 'log_message' in item:
            formatted_log = f"{item['log_level']}: {item['log_message']}"
            self.queue.append((self.processed_count, formatted_log))
            self.processed_count += 1
            return True
        return False

class DataStream:
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []
        
    def register_processor(self, processor: DataProcessor) -> None:
        self.processors.append(processor)
        
    def process_stream(self, data: Any) -> None:
        """Recursively flattens input data and routes to all registered processors."""
        if isinstance(data, list):
            for item in data:
                self.process_stream(item)
        else:
            for processor in self.processors:
                processor.process(data)
                
    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        """Consumes nb elements from processors and delegates to the plugin."""
        for processor in self.processors:
            data_out = processor.output(nb)
            if data_out:
                plugin.process_output(data_out)
                
    def print_statistics(self) -> None:
        """Prints current stream statistics."""
        print("== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data")
            return
        
        for p in self.processors:
            # Format the class name (e.g., NumericProcessor -> Numeric Processor)
            name = p.__class__.__name__.replace("Processor", " Processor")
            print(f"{name}:  total {p.processed_count} items processed, remaining {len(p.queue)} on processor")


if __name__ == "__main__":
    print("$> python3 data_pipeline.py")
    print("=== Code Nexus - Data Pipeline ===")
    
    print("\nInitialize Data Stream...\n")
    stream = DataStream()
    
    stream.print_statistics()
    
    print("\nRegistering Processors\n")
    stream.register_processor(NumericProcessor())
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())
    
    data1 = ['Hello world', [3.14, -1, 2.71], [{'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh instead'}, {'log_level': 'INFO', 'log_message': 'User wil is connected'}], 42, ['Hi', 'five']]
    print(f"Send first batch of data on stream:  {data1}\n")
    stream.process_stream(data1)
    
    stream.print_statistics()
    
    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, CSVExport())
    
    print("\n")
    stream.print_statistics()
    
    data2 = [21, ['I love AI', 'LLMs are wonderful', 'Stay healthy'], [{'log_level': 'ERROR', 'log_message': '500 server crash'}, {'log_level': 'NOTICE', 'log_message': 'Certificate expires in 10 days'}], [32, 42, 64, 84, 128, 168], 'World hello']
    print(f"\nSend another batch of data:  {data2}\n")
    stream.process_stream(data2)
    
    stream.print_statistics()
    
    print("\nSend 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JSONExport())
    
    print("\n")
    stream.print_statistics()
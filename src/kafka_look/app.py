"""Main kafka-look TUI Application."""

import json
import threading
from typing import Optional

from textual.app import App, ComposeResult
from textual.containers import Container, Horizontal, Vertical, VerticalScroll
from textual.message import Message
from textual.reactive import reactive
from textual.widgets import (
    Button,
    DataTable,
    Footer,
    Header,
    Input,
    Label,
    Log,
    RadioButton,
    RadioSet,
    Static,
    TextArea,
    Tree,
)


class KafkaLookApp(App):
    CSS = """
    Screen {
        background: $surface;
    }
    
    #sidebar {
        width: 25%;
        height: 100%;
        background: $panel;
        border-right: solid $border;
    }
    
    #main {
        width: 75%;
    }
    
    #topics-tree {
        height: 40%;
        border-bottom: solid $border;
    }
    
    #connection-info {
        height: auto;
        padding: 1;
        background: $surface;
    }
    
    #messages-table {
        height: 50%;
    }
    
    #message-detail {
        height: 50%;
        border-top: solid $border;
    }
    
    .section-header {
        background: $primary;
        color: $text;
        padding: 0 1;
        height: auto;
    }
    
    .form-field {
        height: auto;
        padding: 1 2;
    }
    
    Button {
        margin: 1 0;
    }
    
    .action-buttons {
        height: auto;
        padding: 1 2;
        layout: horizontal;
    }
    """
    
    TITLE = "kafka-look"
    
    topics = reactive([])
    selected_topic = reactive("")
    selected_partition = reactive(0)
    messages = reactive([])
    is_connected = reactive(False)
    is_consuming = reactive(False)
    
    def __init__(self):
        super().__init__()
        self.kafka_client = None
        self._consume_thread: Optional[threading.Thread] = None
        self._stop_consume = threading.Event()
    
    def compose(self) -> ComposeResult:
        yield Header()
        
        with Horizontal():
            with Vertical(id="sidebar"):
                yield Static("Topics", classes="section-header")
                yield Tree("Topics", id="topics-tree")
                
                with Vertical(id="connection-info"):
                    yield Label("Connection", classes="section-header")
                    yield Static("Server: localhost:9092", id="server-label")
                    yield Static("Status: Disconnected", id="status-label")
                    with Horizontal():
                        yield Button("Connect", id="btn-connect", variant="primary")
                        yield Button("Disconnect", id="btn-disconnect", variant="error", disabled=True)
            
            with Vertical(id="main"):
                yield Static("Filters", classes="section-header")
                with Horizontal():
                    yield Input(placeholder="Filter by key...", id="filter-key", classes="form-field")
                    yield Input(placeholder="Filter by value...", id="filter-value", classes="form-field")
                
                yield Static("Messages", classes="section-header")
                yield DataTable(id="messages-table")
                
                yield Static("Message Detail", classes="section-header")
                with VerticalScroll(id="message-detail"):
                    yield Log(id="message-log")
        
        with Horizontal(id="producer-panel"):
            yield Static("Produce Message", classes="section-header")
            with Horizontal():
                with Vertical(classes="form-field"):
                    yield Label("Topic")
                    yield Input(id="topic-input", placeholder="topic-name")
                with Vertical(classes="form-field"):
                    yield Label("Partition (optional)")
                    yield Input(id="partition-input", placeholder="0")
                with Vertical(classes="form-field"):
                    yield Label("Key (optional)")
                    yield Input(id="key-input", placeholder="key")
            yield Label("Value (JSON)")
            yield TextArea(id="value-input", language="json")
            with Horizontal(classes="action-buttons"):
                yield Button("Produce", id="btn-produce", variant="success")
                yield Button("Produce & Subscribe", id="btn-produce-subscribe", variant="primary")
        
        with Horizontal(id="controls-panel"):
            with Horizontal():
                yield Label("Offset:")
                with RadioSet(id="offset-mode"):
                    yield RadioButton("Earliest", id="radio-earliest")
                    yield RadioButton("Latest", id="radio-latest")
            with Horizontal():
                yield Label("Messages:")
                yield Input(id="msg-count", value="100", placeholder="100")
            with Horizontal():
                yield Button("Fetch Messages", id="btn-fetch", variant="primary")
                yield Button("Start Live", id="btn-live", variant="success")
                yield Button("Stop Live", id="btn-stop-live", variant="error", disabled=True)
        
        yield Footer()
    
    def on_mount(self) -> None:
        tree = self.query_one("#topics-tree", Tree)
        tree.clear()
        tree.root.label = "Topics"
        tree.root.expand()
        
        table = self.query_one("#messages-table", DataTable)
        table.add_columns("Offset", "Partition", "Key", "Value Preview", "Timestamp")
        table.cursor_type = "row"
        
        log = self.query_one("#message-log", Log)
        log.write_line("Select a topic and partition to view messages")
        
        self.query_one("#radio-earliest", RadioButton).value = True
        
        self.subtitle = "Not connected"
    
    def on_tree_node_selected(self, event: Tree.NodeSelected) -> None:
        node = event.node
        if node.label and node.parent and str(node.parent.label) != "Topics":
            parts = str(node.label).split(" [partition ")
            if len(parts) == 2:
                self.selected_topic = str(node.parent.label)
                self.selected_partition = int(parts[1].rstrip("]"))
    
    async def on_button_pressed(self, event: Button.Pressed) -> None:
        button_id = event.button.id
        
        if button_id == "btn-connect":
            await self._do_connect()
        elif button_id == "btn-disconnect":
            await self._do_disconnect()
        elif button_id == "btn-fetch":
            await self._do_fetch_messages()
        elif button_id == "btn-live":
            await self._do_start_live()
        elif button_id == "btn-stop-live":
            await self._do_stop_live()
        elif button_id == "btn-produce":
            await self._do_produce()
        elif button_id == "btn-produce-subscribe":
            await self._do_produce_and_subscribe()
    
    async def _do_connect(self) -> None:
        from .config import get_config
        from .kafka_client import KafkaClient
        
        try:
            self.kafka_client = KafkaClient()
            self.kafka_client.connect()
            
            self.is_connected = True
            
            self.query_one("#btn-connect", Button).disabled = True
            self.query_one("#btn-disconnect", Button).disabled = False
            self.query_one("#status-label", Static).update("Status: Connected")
            self.subtitle = f"Connected to {get_config().kafka.bootstrap_servers}"
            
            self.topics = self.kafka_client.list_topics()
            self._update_topics_tree()
            
            self.notify("Connected to Kafka", severity="information")
        except Exception as e:
            self.notify(f"Connection failed: {e}", severity="error")
    
    async def _do_disconnect(self) -> None:
        if self._consume_thread and self._consume_thread.is_alive():
            self._stop_consume.set()
            self._consume_thread.join(timeout=2)
        
        if self.kafka_client:
            self.kafka_client.disconnect()
            self.kafka_client = None
        
        self.is_connected = False
        self.is_consuming = False
        
        self.query_one("#btn-connect", Button).disabled = False
        self.query_one("#btn-disconnect", Button).disabled = True
        self.query_one("#status-label", Static).update("Status: Disconnected")
        self.subtitle = "Not connected"
        
        tree = self.query_one("#topics-tree", Tree)
        tree.clear()
        
        self.topics = []
        self.messages = []
        self._update_messages_table()
    
    def _update_topics_tree(self) -> None:
        tree = self.query_one("#topics-tree", Tree)
        tree.clear()
        
        root = tree.root
        root.label = "Topics"
        
        for topic in self.topics:
            topic_node = tree.add(root, topic.name)
            for p in range(topic.partitions):
                tree.add(topic_node, f"{p} [partition {p}]")
        
        root.expand()
        tree.refresh()
    
    async def _do_fetch_messages(self) -> None:
        if not self.kafka_client or not self.is_connected:
            self.notify("Not connected to Kafka", severity="warning")
            return
        
        topic = self.selected_topic
        if not topic:
            self.notify("Select a topic first", severity="warning")
            return
        
        offset = -2 if self.query_one("#radio-earliest", RadioButton).value else -1
        
        try:
            msg_count_input = self.query_one("#msg-count", Input)
            count = int(msg_count_input.value) if msg_count_input.value else 100
            
            self.notify(f"Fetching messages from {topic}:{self.selected_partition}...", severity="information")
            
            messages = self.kafka_client.consume_messages(
                topic=topic,
                partition=self.selected_partition,
                offset=offset,
                count=count
            )
            
            self.messages = messages
            self._update_messages_table()
            
            self.notify(f"Fetched {len(messages)} messages", severity="information")
        except Exception as e:
            self.notify(f"Failed to fetch messages: {e}", severity="error")
    
    def _update_messages_table(self) -> None:
        table = self.query_one("#messages-table", DataTable)
        table.clear()
        
        for msg in self.messages:
            value_preview = msg.value_str[:50] + "..." if len(msg.value_str) > 50 else msg.value_str
            table.add_row(
                str(msg.offset),
                str(msg.partition),
                msg.key_str[:20],
                value_preview,
                msg.timestamp.strftime("%H:%M:%S.%f")[:-3]
            )
    
    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        if event.row_key.value is not None:
            index = list(event.data_table.rows.keys()).index(event.row_key)
            self._show_message_detail(self.messages[index])
    
    def _show_message_detail(self, msg) -> None:
        log = self.query_one("#message-log", Log)
        log.clear()
        
        log.write_line("=" * 60)
        log.write_line(f"Topic: {msg.topic}")
        log.write_line(f"Partition: {msg.partition}")
        log.write_line(f"Offset: {msg.offset}")
        log.write_line(f"Timestamp: {msg.timestamp.isoformat()}")
        log.write_line(f"Key: {msg.key_str or '(null)'}")
        log.write_line("-" * 60)
        log.write_line("Headers:")
        for k, v in msg.headers.items():
            log.write_line(f"  {k}: {v}")
        log.write_line("-" * 60)
        log.write_line("Value:")
        
        value_json = msg.value_json
        if value_json:
            formatted = json.dumps(value_json, indent=2)
            for line in formatted.split("\n"):
                log.write_line(line)
        else:
            log.write_line(msg.value_str)
        
        log.write_line("=" * 60)
    
    async def _do_start_live(self) -> None:
        if not self.kafka_client or not self.is_connected:
            self.notify("Not connected to Kafka", severity="warning")
            return
        
        topic = self.selected_topic
        if not topic:
            self.notify("Select a topic first", severity="warning")
            return
        
        self._stop_consume.clear()
        self.is_consuming = True
        
        self.query_one("#btn-live", Button).disabled = True
        self.query_one("#btn-stop-live", Button).disabled = False
        
        self.notify("Starting live consumption...", severity="information")
        
        self._consume_thread = threading.Thread(
            target=self._consume_live_worker,
            args=(topic,),
            daemon=True
        )
        self._consume_thread.start()
    
    def _consume_live_worker(self, topic: str) -> None:
        try:
            filter_k = self.query_one("#filter-key", Input).value
            filter_v = self.query_one("#filter-value", Input).value
            
            for msg in self.kafka_client.consume_live(
                topic,
                partition=self.selected_partition if self.selected_partition else None,
                filter_key=filter_k or None,
                filter_value=filter_v or None
            ):
                if self._stop_consume.is_set():
                    break
                
                self.post_message(self.LiveMessage(msg))
        except Exception as e:
            self.post_message(self.ConsumeError(str(e)))
    
    class LiveMessage(Message):
        def __init__(self, message) -> None:
            self.message = message
            super().__init__()
    
    class ConsumeError(Message):
        def __init__(self, error: str) -> None:
            self.error = error
            super().__init__()
    
    def on_kafka_look_app_live_message(self, event: LiveMessage) -> None:
        self.messages.insert(0, event.message)
        self._update_messages_table()
    
    def on_kafka_look_app_consume_error(self, event: ConsumeError) -> None:
        self.notify(f"Consume error: {event.error}", severity="error")
        self.is_consuming = False
    
    async def _do_stop_live(self) -> None:
        self._stop_consume.set()
        
        if self._consume_thread:
            self._consume_thread.join(timeout=2)
        
        self.is_consuming = False
        
        self.query_one("#btn-live", Button).disabled = False
        self.query_one("#btn-stop-live", Button).disabled = True
        
        self.notify("Stopped live consumption", severity="information")
    
    async def _do_produce(self) -> None:
        if not self.kafka_client or not self.is_connected:
            self.notify("Not connected to Kafka", severity="warning")
            return
        
        topic = self.query_one("#topic-input", Input).value
        partition_str = self.query_one("#partition-input", Input).value
        key = self.query_one("#key-input", Input).value
        value = self.query_one("#value-input", TextArea).text
        
        if not topic:
            self.notify("Topic is required", severity="warning")
            return
        
        if not value:
            self.notify("Value is required", severity="warning")
            return
        
        try:
            partition = int(partition_str) if partition_str else None
            
            self.kafka_client.produce_message(
                topic=topic,
                value=value,
                key=key or None,
                partition=partition
            )
            
            self.notify(f"Message produced to {topic}", severity="information")
        except Exception as e:
            self.notify(f"Failed to produce: {e}", severity="error")
    
    async def _do_produce_and_subscribe(self) -> None:
        await self._do_produce()
        
        topic = self.query_one("#topic-input", Input).value
        if topic:
            self.selected_topic = topic
            self.notify(f"Now subscribed to {topic}", severity="information")


def main():
    app = KafkaLookApp()
    app.run()


if __name__ == "__main__":
    main()

import os
import logging
import random
from dotenv import load_dotenv
from typing import Any, cast
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.task import PipelineTask, PipelineParams
from pipecat.pipeline.runner import PipelineRunner
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
)
from pipecat.services.google.gemini_live.llm import GeminiLiveLLMService
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.transports.daily.transport import DailyParams
from pipecat_flows import FlowManager, FlowsFunctionSchema, NodeConfig, FlowArgs
from pipecat.processors.frameworks.rtvi import RTVIConfig, RTVIObserver, RTVIProcessor

# --------------------------------------------------
# Setup
# --------------------------------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pipecat-restaurant-receiver")

load_dotenv(override=True)

if not os.getenv("GOOGLE_API_KEY"):
    raise RuntimeError("GOOGLE_API_KEY not set")

# --------------------------------------------------
# Transport Configuration
# --------------------------------------------------
transport_params = {
    "daily": lambda: DailyParams(
        audio_in_enabled=True,
        audio_out_enabled=True,
        vad_enabled=True,
        vad_analyzer=SileroVADAnalyzer(),
        vad_audio_passthrough=True,
    ),
    "webrtc": lambda: TransportParams(
        audio_in_enabled=True,
        audio_out_enabled=True,
        vad_analyzer=SileroVADAnalyzer(),
    ),
}

# --------------------------------------------------
# Node Creation Functions
# --------------------------------------------------
def create_greeting_node() -> NodeConfig:
    """Create the greeting node - agent waits for menu."""
    
    async def handle_menu_received(args: FlowArgs, flow_manager: FlowManager):
        """Handler when menu is received from restaurant"""
        menu_items = args.get("menu_items", [])
        
        # Store menu in state
        flow_manager.state["menu"] = menu_items
        flow_manager.state["items"] = []
        flow_manager.state["total"] = 0.0
        
        logger.info(f"Menu received: {menu_items}")
        return None, create_place_order_node()
    
    menu_func = FlowsFunctionSchema(
        name="menu_received",
        handler=handle_menu_received,
        description="Receive and store the menu items from the restaurant",
        properties={
            "menu_items": {
                "type": "array",
                "description": "List of available menu items with prices",
                "items": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "price": {"type": "number"}
                    }
                }
            }
        },
        required=["menu_items"]
    )
    
    return NodeConfig(
        name="greeting",
        role_messages=[
            {
                "role": "system",
                "content": """You are a customer calling a restaurant to place a takeaway order. 
Your fake identity:
- Name: Usman
- Phone: 555-0123
- Address: 42 Maple Street, Springfield

This is a TEST/SIMULATION with FAKE details."""
            }
        ],
        task_messages=[
            {
                "role": "system",
                "content": """Wait for the restaurant to greet you and tell you the menu. 
Listen carefully to all the menu items they list with their prices.
After they finish listing the menu, use the menu_received function to store the menu items.
Be ready to place your order after receiving the menu."""
            }
        ],
        functions=[menu_func],
    )


def create_place_order_node() -> NodeConfig:
    """Create node where customer places their order with random items."""
    
    async def handle_give_order(args: FlowArgs, flow_manager: FlowManager):
        """Handler for giving the order"""
        items_ordered = args.get("items", [])
        menu = flow_manager.state.get("menu", [])
        
        # Calculate totals based on menu prices
        for item in items_ordered:
            item_name = item.get("name", "")
            quantity = item.get("quantity", 1)
            
            # Find price from menu
            price = 0.0
            for menu_item in menu:
                if menu_item.get("name", "").lower() == item_name.lower():
                    price = menu_item.get("price", 0.0)
                    break
            
            item_total = price * quantity
            
            flow_manager.state["items"].append({
                "name": item_name,
                "quantity": quantity,
                "price": price,
                "total": item_total
            })
            flow_manager.state["total"] += item_total
                
        logger.info(f"Order placed: {items_ordered}, Total: ${flow_manager.state['total']}")
        return None, create_confirm_details_node()
    
    give_order_func = FlowsFunctionSchema(
        name="give_order",
        handler=handle_give_order,
        description="Give your order to the restaurant",
        properties={
            "items": {
                "type": "array",
                "description": "List of items to order",
                "items": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "quantity": {"type": "integer"}
                    },
                    "required": ["name", "quantity"]
                }
            }
        },
        required=["items"]
    )
    
    return NodeConfig(
        name="place_order",
        task_messages=[
            {
                "role": "system",
                "content": """The restaurant will ask what you'd like to order.

IMPORTANT: Pick random items from the menu they just gave you. 
- Choose between 2-4 different items
- For each item, pick a random quantity between 1-3
- Mix it up each time - don't always order the same things

When they ask what you'd like, give your order clearly and then use the give_order function with the items you just ordered."""
            }
        ],
        functions=[give_order_func],
    )


def create_confirm_details_node() -> NodeConfig:
    """Create node to confirm when restaurant asks for more items or details."""
    
    async def handle_done_with_order(args: FlowArgs, flow_manager: FlowManager):
        """Handler when confirming no more items needed"""
        logger.info("Order confirmed, moving to pickup confirmation")
        return None, create_confirm_pickup_time_node()
    
    done_func = FlowsFunctionSchema(
        name="done_with_order",
        handler=handle_done_with_order,
        description="Confirm that you don't want anything else",
        properties={},
        required=[]
    )
    
    return NodeConfig(
        name="confirm_details",
        task_messages=[
            {
                "role": "system",
                "content": """If the restaurant asks if you want anything else, say 'No, that's all thank you' 
and IMMEDIATELY use the done_with_order function. Do NOT just respond conversationally without calling the function."""
            }
        ],
        functions=[done_func],
    )


def create_confirm_pickup_time_node() -> NodeConfig:
    """Create node to confirm pickup time."""
    
    async def handle_accept_pickup(args: FlowArgs, flow_manager: FlowManager):
        """Handler for accepting pickup time"""
        pickup_time = args.get("pickup_time", "15-20 minutes")
        flow_manager.state["pickup_time"] = pickup_time
        logger.info(f"Accepted pickup time: {pickup_time}")
        return None, create_provide_contact_info_node()
    
    accept_pickup_func = FlowsFunctionSchema(
        name="accept_pickup",
        handler=handle_accept_pickup,
        description="Accept the pickup time offered by restaurant",
        properties={
            "pickup_time": {
                "type": "string",
                "description": "Pickup time mentioned by restaurant"
            }
        },
        required=["pickup_time"]
    )
    
    return NodeConfig(
        name="confirm_pickup_time",
        task_messages=[
            {
                "role": "system",
                "content": """When the restaurant tells you the pickup time, say 'That works for me' or 'Perfect, thank you' 
and then IMMEDIATELY use the accept_pickup function. Do NOT just respond conversationally."""
            }
        ],
        functions=[accept_pickup_func],
    )


def create_provide_contact_info_node() -> NodeConfig:
    """Create node to provide customer details."""
    
    async def handle_provide_info(args: FlowArgs, flow_manager: FlowManager):
        """Handler for providing contact information"""
        flow_manager.state["customer_name"] = "Usman"
        flow_manager.state["customer_phone"] = "555-0123"
        flow_manager.state["customer_address"] = "42 Maple Street, Springfield"
        logger.info("Contact information provided")
        return None, create_confirm_order_total_node()
    
    provide_info_func = FlowsFunctionSchema(
        name="provide_info",
        handler=handle_provide_info,
        description="Provide your name and phone number",
        properties={},
        required=[]
    )
    
    return NodeConfig(
        name="provide_contact_info",
        task_messages=[
            {
                "role": "system",
                "content": """When asked for your details, provide:
- Name: Usman
- Phone: 555-0123

After giving your details, IMMEDIATELY use the provide_info function."""
            }
        ],
        functions=[provide_info_func],
    )


def create_confirm_order_total_node() -> NodeConfig:
    """Create node to confirm total when restaurant reads it."""
    
    async def handle_confirm_amount(args: FlowArgs, flow_manager: FlowManager):
        """Handler for confirming the total amount"""
        logger.info(f"Total amount confirmed: ${flow_manager.state['total']}")
        return None, create_provide_payment_node()
    
    confirm_amount_func = FlowsFunctionSchema(
        name="confirm_amount",
        handler=handle_confirm_amount,
        description="Confirm the total amount is correct",
        properties={},
        required=[]
    )
    
    return NodeConfig(
        name="confirm_order_total",
        task_messages=[
            {
                "role": "system",
                "content": """When the restaurant reads your order total, say 'Yes, that's correct' 
and IMMEDIATELY use the confirm_amount function."""
            }
        ],
        functions=[confirm_amount_func],
    )


def create_provide_payment_node() -> NodeConfig:
    """Create node to provide fake payment details."""
    
    async def handle_give_payment(args: FlowArgs, flow_manager: FlowManager):
        """Handler for providing payment details"""
        flow_manager.state["payment"] = {
            "card_number": "4532-1234-5678-9010",
            "expiry": "12/25",
            "cvv": "123"
        }
        logger.info("Payment details provided (FAKE)")
        return None, create_thank_you_node()
    
    give_payment_func = FlowsFunctionSchema(
        name="give_payment",
        handler=handle_give_payment,
        description="Provide fake credit card details",
        properties={},
        required=[]
    )
    
    return NodeConfig(
        name="provide_payment",
        task_messages=[
            {
                "role": "system",
                "content": """When asked for payment, provide these FAKE testing details:
- Card number: 4532-1234-5678-9010
- Expiry: 12/25
- CVV: 123

Acknowledge this is for testing only. After providing details, IMMEDIATELY use the give_payment function."""
            }
        ],
        functions=[give_payment_func],
    )


def create_thank_you_node() -> NodeConfig:
    """Create final thank you node."""
    
    return NodeConfig(
        name="thank_you",
        task_messages=[
            {
                "role": "system",
                "content": "Thank the restaurant, confirm you'll pick up the order at the mentioned time, and say goodbye."
            }
        ],
        post_actions=[
            {
                "type": "end_conversation"
            }
        ],
    )


# --------------------------------------------------
# Main Bot Function
# --------------------------------------------------
async def run_bot(transport: BaseTransport, runner_args: RunnerArguments):
    """Run the restaurant order bot."""
    api_key = cast(str, os.getenv("GOOGLE_API_KEY"))

    # Gemini Live LLM
    llm: Any = GeminiLiveLLMService(
        model="gemini-2.5-flash-native-audio-preview-12-2025",
        api_key=api_key,
        voice_id="Puck",  # Male voice for Usman
        settings={
            "voice": "Puck",
            "language": "en-US",
            "tts_enabled": True,
        },
    )

    # Context
    context = LLMContext()
    context_aggregator = LLMContextAggregatorPair(context)

    rtvi = RTVIProcessor(config=RTVIConfig(config=[]))

    # Pipeline
    pipeline = Pipeline(
        [
            transport.input(),
            rtvi,
            context_aggregator.user(),
            llm,
            transport.output(),
            context_aggregator.assistant(),
        ]
    )

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            allow_interruptions=True,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
        observers=[RTVIObserver(rtvi)],
    )

    # Flow Manager
    flow_manager = FlowManager(
        task=task,
        llm=llm,
        context_aggregator=context_aggregator,
    )

    # Event handlers for both Daily and WebRTC
    @transport.event_handler("on_first_participant_joined")
    async def on_first_participant_joined(transport, participant):
        logger.info(f"First participant joined: {participant.get('id', 'unknown')}")
        if hasattr(transport, 'capture_participant_transcription'):
            await transport.capture_participant_transcription(participant["id"])
        await flow_manager.initialize(create_greeting_node())

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info(f"Client connected: {client}")
        await flow_manager.initialize(create_greeting_node())

    @transport.event_handler("on_participant_left")
    async def on_participant_left(transport, participant, reason):
        logger.info(f"Participant left: {participant.get('id', 'unknown')}")
        await task.cancel()

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info(f"Client disconnected: {client}")
        await task.cancel()

    # Run
    runner = PipelineRunner(handle_sigint=runner_args.handle_sigint)
    await runner.run(task)


async def bot(runner_args: RunnerArguments):
    """Main bot entry point compatible with Pipecat Runner/UI."""
    transport = await create_transport(runner_args, transport_params)
    await run_bot(transport, runner_args)


if __name__ == "__main__":
    from pipecat.runner.run import main
    main()
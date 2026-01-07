import os
import logging
from dotenv import load_dotenv

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.task import PipelineTask, PipelineParams
from pipecat.pipeline.runner import PipelineRunner
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
)


from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.transports.base_transport import TransportParams

from pipecat.services.google import GeminiLiveLLMService
from pipecat_flows import FlowManager, FlowConfig
from pipecat_flows import NodeConfig
from pipecat.audio.vad.silero import SileroVADAnalyzer
from typing import cast


# --------------------------------------------------
# Setup
# --------------------------------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pipecat-fake-order")

load_dotenv()

if not os.getenv("GOOGLE_API_KEY"):
    raise RuntimeError("GOOGLE_API_KEY not set")

# --------------------------------------------------
# System Prompt
# --------------------------------------------------
SYSTEM_PROMPT = """
You are a restaurant voice assistant for testing purposes.

The customer wants to place a takeaway order.
Follow this flow naturally:
1. Greet the customer
2. Take the takeaway order
3. Confirm pickup time
4. Ask for name and phone number
5. Confirm total expense
6. Collect fake credit card details step-by-step
7. Confirm order completion

Menu:
Pizza ($10), Salad ($5), Ice Cream ($3), Coffee ($2)

All payment details are fake and for testing only.
"""

# --------------------------------------------------
# Flow Nodes
# --------------------------------------------------
def create_greeting_flow() -> FlowConfig:
    return FlowConfig(
        initial_node="greeting",
        nodes={
            "greeting": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": SYSTEM_PROMPT
                    }
                ],
                "functions": [],
                "pre_actions": [],
                "post_actions": [],
            }
        }
    )

# --------------------------------------------------
# Transport
# --------------------------------------------------
transport = TransportParams(
    audio_in_enabled=True,
    audio_out_enabled=True,
    vad_analyzer=SileroVADAnalyzer(),
)

# --------------------------------------------------
# Gemini Live LLM
# --------------------------------------------------

api_key = cast(str, os.getenv("GOOGLE_API_KEY"))

llm = GeminiLiveLLMService(
    api_key=api_key,
    model="gemini-2.5-flash-native-audio-preview-12-2025",
    voice_id="Kore",
    settings={
        "language": "en-GB",
        "tts_enabled": True,
    },
)

# --------------------------------------------------
# Context
# --------------------------------------------------
context = LLMContext()
context_aggregator = LLMContextAggregatorPair(context)

# --------------------------------------------------
# Pipeline
# --------------------------------------------------
pipeline = Pipeline(
    [
        transport.input(),
        context_aggregator.user(),
        llm,
        transport.,
        context_aggregator.assistant(),
    ]
)

task = PipelineTask(
    pipeline,
    params=PipelineParams(
        allow_interruptions=True,
        enable_metrics=True,
    ),
)

# --------------------------------------------------
# Flow Manager
# --------------------------------------------------
flow_manager = FlowManager(
    task=task,
    llm=llm,
    context_aggregator=context_aggregator,
    transport=transport,
)

# --------------------------------------------------
# Transport Events
# --------------------------------------------------
@transport.event_handler("on_client_connected")
async def on_client_connected(transport, client):
    logger.info("Client connected")
    await flow_manager.initialize(create_greeting_node())

@transport.event_handler("on_client_disconnected")
async def on_client_disconnected(transport, client):
    logger.info("Client disconnected")
    await task.cancel()

# --------------------------------------------------
# Run
# --------------------------------------------------
async def main():
    runner = PipelineRunner()
    await runner.run(task)

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())

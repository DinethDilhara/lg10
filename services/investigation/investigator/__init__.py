"""Evidence-grounded investigation. Tracing is deliberately disabled for this MVP."""
import os
os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"

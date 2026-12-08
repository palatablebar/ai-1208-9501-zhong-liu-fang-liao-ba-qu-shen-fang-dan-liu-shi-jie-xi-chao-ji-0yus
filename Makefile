.PHONY: test demo bench fuzz serve clean

PYTHONPATH := src

test:
	PYTHONPATH=$(PYTHONPATH) python3 -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=$(PYTHONPATH) python3 -m onco_plan_stream.cli demo

bench:
	PYTHONPATH=$(PYTHONPATH) python3 -m onco_plan_stream.cli bench --items 600

fuzz:
	PYTHONPATH=$(PYTHONPATH) python3 -m onco_plan_stream.cli fuzz --seed 42 --iterations 40

serve:
	PYTHONPATH=$(PYTHONPATH) python3 -m onco_plan_stream.cli serve --host 0.0.0.0 --port 8000

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true

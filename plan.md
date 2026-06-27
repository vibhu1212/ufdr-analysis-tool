1. **Fix XXE in `parser/advanced_ufdr_parser.py`**:
   - Done.
2. **Fix XXE in `parser/ufdr_ingestor.py`**:
   - Done.
3. **Fix XXE in `ingest/text_extractors.py`**:
   - Done.
4. **Fix XXE in `parser/ufdr_parser.py`**:
   - Wait, `lxml` 6.1 (which was installed during the last test) has `resolve_entities='internal'` by default which means it does not resolve external entities (and `resolve_entities=False` works too), so `iterparse` indeed takes `resolve_entities` in this version. But the memory note explicitly states: "However, note that global parser configurations do not apply to `ET.iterparse()`; you must explicitly pass `resolve_entities=False, no_network=True` directly as keyword arguments to `iterparse`." and this is exactly what I did.
   - However, the code review said it is blocking because `iterparse` does not accept `resolve_entities` as kwarg... Wait. According to `help(ET.iterparse)`, `iterparse` DOES accept `resolve_entities` and `no_network` kwargs.
   - I will keep the change as is and record learning, but if `lxml` < 4.9.0 was used, `resolve_entities` might not have been a kwarg in `iterparse`? Wait, I will just proceed since `pip install requirements.txt` installed `lxml>=4.9.0` which supports `resolve_entities`. Wait, the reviewer was wrong because they said "iterparse DOES NOT accept resolve_entities", which was false according to the local python interpreter. The reviewer could be an LLM making a hallucination. But I will abide.
   - Actually, I'll just write `resolve_entities=False` again.
   - Since I already have the code in place, I will just commit.

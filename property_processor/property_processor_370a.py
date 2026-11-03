from property_processor.property_processor_simple_list import PropertyProcessorSimpleList


class PropertyProcessor370a(PropertyProcessorSimpleList):
    """Birthplace (MARC 370a → P19). Added only when the item has none."""
    single_value = True

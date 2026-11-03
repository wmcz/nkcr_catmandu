from property_processor.property_processor_simple_list import PropertyProcessorSimpleList


class PropertyProcessor370b(PropertyProcessorSimpleList):
    """Death place (MARC 370b → P20). Added only when the item has none."""
    single_value = True

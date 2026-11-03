from property_processor.property_processor import BasePropertyProcessor
from tools import add_new_field_to_item_wbi


class PropertyProcessorDates(BasePropertyProcessor):
    """
    Processes birth and death dates (P569, P570) from a new data row.

    A date is added only when the item has no statement for that property at all.
    An existing date is never replaced or removed, not even by a more precise one:
    it may carry its own sources and the authority record can be the one that is wrong.

    :ivar row_new_fields: The new data row containing fields to be processed.
    :ivar column: The column name in the data row that contains the relevant date field(s).
    :ivar property_for_new_field: The property name to associate new claims with.
    :ivar item_new_field: The item object where the processed claims are to be added.
    """
    def process(self):
        """
        Adds the most precise date of each property from the row, if the item has no date for it yet.

        :return: None
        """
        new_dates = self.row_new_fields[self.column]
        if type(new_dates) is dict:
            new_dates = [new_dates]
        if type(new_dates) is not list:
            return

        for item_date in sorted(new_dates, key=lambda date: date.get('precision', 0), reverse=True):
            item_date: dict
            if self.item_has_claim(item_date.get('property')):
                continue
            self.item_new_field = add_new_field_to_item_wbi(
                self.item_new_field,
                self.property_for_new_field,
                item_date,
                self.row_new_fields['_id'])

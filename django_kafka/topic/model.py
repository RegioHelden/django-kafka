import contextlib
from abc import ABC
from collections.abc import Sequence
from functools import cached_property

from confluent_kafka.serialization import MessageField
from django.core.exceptions import ObjectDoesNotExist
from django.db.models import Model

from django_kafka.exceptions import DjangoKafkaError
from django_kafka.topic import TopicConsumer


class ModelTopicConsumer(TopicConsumer, ABC):
    """Syncs abstract kafka messages directly in to Django model instances"""

    model: type[Model] | None = None  # override get_model for dynamic model lookups
    exclude_fields: list[str] | None = None  # fields to ignore from message value
    deletion_key: str | None = "__deleted"  # value field that flags deletion
    lookup_fields: Sequence[str] | None = ("pk",)  # set as None for the whole key

    def __init__(self, **kwargs):
        # local override of class values
        for field in ("deletion_key", "lookup_fields"):
            if field in kwargs:
                setattr(self, field, kwargs.pop(field))

        super().__init__(**kwargs)

    @cached_property
    def _field_filter(self):
        """returns a callable dropping `exclude_fields` from a message value"""
        if not self.exclude_fields:
            return lambda message: message

        excluded = set(self.exclude_fields)
        return lambda message: {
            name: value for name, value in message.items() if name not in excluded
        }

    def transform(self, model, value) -> dict:
        """
        Filters key fields and runs defined `transform_{key}` methods.

        Value fields can be transformed by defining a `transform_{key}` method.
        """
        transformed_value = {}
        for field_name, field_value in self._field_filter(value).items():
            if transform_method := getattr(self, f"transform_{field_name}", None):
                new_key, new_value = transform_method(model, field_name, field_value)
                transformed_value[new_key] = new_value
            else:
                transformed_value[field_name] = field_value
        return transformed_value

    def get_defaults(self, model, value) -> dict:
        """
        Returns instance update_or_create defaults from the message value.
        """
        return {
            field_name: field_value
            for field_name, field_value in value.items()
            if self.model_has_field(model, field_name)
        }

    def is_deletion(self, model, key, value) -> bool:
        """
        Returns whether the message represents a deletion.

        A `None` value is always treated as a tombstone. When `deletion_key`
        is set, that field in the value is also checked for a truthy boolean
        or `"true"` string marker. Override for non-standard schemes.
        """
        if value is None:
            return True

        if self.deletion_key:
            deleted = value.get(self.deletion_key)
            if isinstance(deleted, bool):
                return deleted
            if isinstance(deleted, str):
                return deleted.lower() == "true"

        return False

    def get_lookup_fields(self, model) -> list[str] | None:
        """returns the fields identifying the model instance, None for the whole key"""
        if self.lookup_fields is not None:
            return [
                model._meta.pk.name if field == "pk" else field
                for field in self.lookup_fields
            ]
        return None

    def get_lookup_kwargs(self, model, key, value) -> dict:
        """returns the lookup kwargs used for filtering the model instance"""
        lookup_fields = self.get_lookup_fields(model)
        if lookup_fields is None:
            return key  # whole key has been indicated

        def __get_lookup_value(field, key, value):
            # value first so the key can be adjusted for partitioning
            if value and field in value:
                return value[field]
            if key and field in key:
                return key[field]

            raise DjangoKafkaError(f"lookup field {field} missing from message")

        return {field: __get_lookup_value(field, key, value) for field in lookup_fields}

    def get_deletion_lookup_kwargs(self, model, key, value) -> dict:
        """hook to allow overriding lookup kwargs for deletions"""
        return self.get_lookup_kwargs(model, key, value)

    def sync(self, model, key, value) -> tuple[Model, bool] | None:

        if self.is_deletion(model, key, value):
            with contextlib.suppress(ObjectDoesNotExist):
                lookup = self.get_deletion_lookup_kwargs(model, key, value)
                model.objects.get(**lookup).delete()
            return None

        lookup = self.get_lookup_kwargs(model, key, value)
        transformed_value = self.transform(model, value)
        defaults = self.get_defaults(model, transformed_value)
        return model.objects.update_or_create(**lookup, defaults=defaults)

    def get_model(self, key, value) -> type[Model]:
        if self.model:
            return self.model
        raise DjangoKafkaError(
            "Cannot obtain model: either define a default model or override get_model",
        )

    def model_has_field(self, model: type[Model], field_name: str) -> bool:
        return (
            field_name in model._meta._forward_fields_map
            or field_name in model._meta.fields_map
        )

    def consume(self, msg):
        key = self.deserialize(msg.key(), MessageField.KEY, msg.headers())
        value = self.deserialize(msg.value(), MessageField.VALUE, msg.headers())
        model = self.get_model(key, value)
        self.sync(model, key, value)

import json

from channels.db import database_sync_to_async
from channels.generic.websocket import AsyncJsonWebsocketConsumer
from django.contrib.auth import get_user_model

from .models import messages as MassageModel, Groups, Group_chat

User = get_user_model()


def get_chat_room_name(user1_id, user2_id):
    min_id, max_id = sorted([user1_id, user2_id])
    return f"chat_{min_id}_{max_id}"


class ChatConsumer(AsyncJsonWebsocketConsumer):
    async def connect(self):
        user = self.scope["user"]
        if not user.is_authenticated:
            await self.close()
            return

        other_user_id = int(self.scope["url_route"]["kwargs"]["user_id"])
        self.other_user = await self.get_user(other_user_id)
        if self.other_user is None:
            await self.close()
            return

        self.room_group_name = get_chat_room_name(user.id, other_user_id)
        await self.channel_layer.group_add(self.room_group_name, self.channel_name)
        await self.accept()

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.room_group_name, self.channel_name)

    async def receive_json(self, content, **kwargs):
        message = content.get("message")
        if not message:
            return

        sender = self.scope["user"]
        msg = await self.save_private_message(sender, self.other_user, message)

        payload = {
            "message_type": "chat",
            "sender_id": sender.id,
            "sender_username": sender.username,
            "receiver_id": self.other_user.id,
            "content": msg.content,
            "image_url": msg.image.url if msg.image else None,
            "video_url": msg.video.url if msg.video else None,
            "created_at": msg.created_at.isoformat(),
        }

        await self.channel_layer.group_send(
            self.room_group_name,
            {
                "type": "chat.message",
                "message": payload,
            },
        )

    async def chat_message(self, event):
        await self.send_json(event["message"])

    @database_sync_to_async
    def get_user(self, pk):
        try:
            return User.objects.get(pk=pk)
        except User.DoesNotExist:
            return None

    @database_sync_to_async
    def save_private_message(self, sender, receiver, content):
        return MassageModel.objects.create(sender=sender, receiver=receiver, content=content)


class GroupChatConsumer(AsyncJsonWebsocketConsumer):
    async def connect(self):
        user = self.scope["user"]
        if not user.is_authenticated:
            await self.close()
            return

        group_id = int(self.scope["url_route"]["kwargs"]["group_id"])
        self.group = await self.get_group(group_id)
        if self.group is None or not await self.is_group_member(user, self.group):
            await self.close()
            return

        self.room_group_name = f"group_{group_id}"
        await self.channel_layer.group_add(self.room_group_name, self.channel_name)
        await self.accept()

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.room_group_name, self.channel_name)

    async def receive_json(self, content, **kwargs):
        message = content.get("message")
        if not message:
            return

        sender = self.scope["user"]
        msg = await self.save_group_message(self.group, sender, message)

        payload = {
            "message_type": "group",
            "group_id": self.group.id,
            "sender_id": sender.id,
            "sender_username": sender.username,
            "content": msg.message,
            "image_url": msg.image.url if msg.image else None,
            "video_url": msg.video.url if msg.video else None,
            "created_at": msg.created_at.isoformat(),
        }

        await self.channel_layer.group_send(
            self.room_group_name,
            {
                "type": "group.message",
                "message": payload,
            },
        )

    async def group_message(self, event):
        await self.send_json(event["message"])

    @database_sync_to_async
    def get_group(self, pk):
        try:
            return Groups.objects.get(pk=pk)
        except Groups.DoesNotExist:
            return None

    @database_sync_to_async
    def is_group_member(self, user, group):
        return group.members.filter(id=user.id).exists()

    @database_sync_to_async
    def save_group_message(self, group, sender, message):
        return Group_chat.objects.create(group=group, sender=sender, message=message)

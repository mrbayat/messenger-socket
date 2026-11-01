# ۱۷. `group:members:online`

تعداد اعضای **دیگر** گروه که برای شما (با فیلتر حریم‌خصوصی) به‌صورت
`ONLINE` دیده می‌شوند.

## درخواست

```json
{ "groupId": "<UUIDv7>" }
```

هویت از session است. هر عضو فعال (وب و موبایل).

## موفقیت — `group:members:online:ack`

```json
{
  "event": "group:members:online:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "onlineCount": 4
  }
}
```

- فقط به سوکت صدا‌زننده.
- درخواست‌کننده از شمارش حذف می‌شود (`excludeUserID`).
- عضو hidden / offline / denied شمارش نمی‌شود.
- `onlineCount: 0` موفقیت است (نه miss).

## Miss — `group:notfound`

گروه نامعلوم یا شما عضو فعال نیستید. مثل بقیهٔ خواندن‌های گروهی.

## نکات کلاینت

- اشتراک زنده نیست؛ برای عدد تازه دوباره صدا بزنید.
- تغییر حضور تک‌کاربره همچنان از `user:presence:update` می‌آید
  (اگر سابسکرایب کرده باشید).

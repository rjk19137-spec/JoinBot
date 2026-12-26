"""JoinBot's built-in About page. Edit this file to change About copy only."""

ABOUT_TEMPLATE = (
    "<b><u>ABOUT JOINBOT</u></b>\n\n<i>"
    "<b>JoinBot helps channel and group owners manage incoming join requests automatically. "
    "It is designed to make joining easier for members and reduce manual work for administrators.</b>\n\n"
    "<b>ʜᴏᴡ ᴛᴏ ᴜsᴇ</b>\n"
    "<b>1. Add JoinBot to your channel or group.</b>\n"
    "<b>2. Promote it to administrator.</b>\n"
    "<b>3. Give it the Invite Users / Add Members permission.</b>\n"
    "<b>4. Turn on join requests in your channel or group.</b>\n\n"
    "<b>ғᴏʀ ᴍᴇᴍʙᴇʀs</b>\n"
    "<b>Open the channel or group invite link and submit a join request. "
    "JoinBot will approve the request automatically when it has the required access.</b>\n\n"
    "<b>ᴘʟᴇᴀsᴇ ɴᴏᴛᴇ</b>\n"
    "<b>The bot must remain an administrator with the required permission. "
    "If a request is not approved, contact the channel or group administrator.</b>\n\n"
    "<b>✦ Simple joining. Less manual work.</b>\n\n"
    "<b>✦ ɪɴғᴏʀᴍᴀᴛɪᴏɴ</b>\n"
    "<b>➤ ɴᴀᴍᴇ :        {bot_mention}</b>\n"
    "<b>➤ ᴄʀᴇᴀᴛᴏʀ :  ʏᴜᴛᴀ</b>\n"
    "<b>➤ ᴏᴡɴᴇʀ :      𝓚𝔂𝓸ᴋᴏ</b>\n"
    "<b>➤ ᴍᴀᴅᴇ ғᴏʀ : {anime}</b>\n"
    "<b>➤ ᴠᴇʀsɪᴏɴ :    ✧ ᴠ 0.1 ⚡</b></i>"
)


def build_about_text(bot_mention):
    return ABOUT_TEMPLATE.replace("{bot_mention}", bot_mention).replace(
        "{anime}", '<a href="http://t.me/lexianime">Lexi Anime</a>'
    )

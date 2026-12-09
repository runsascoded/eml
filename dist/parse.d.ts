import { RawEmail } from 'postal-mime';
export { RawEmail } from 'postal-mime';
import { M as Message } from './types-DAtuChoP.js';

/**
 * `.eml` → a wire-format `Message`, via postal-mime (runs in browsers, Node and Cloudflare Workers). The twin of eml's
 * Python `eml.message.parse_message`; `fixtures/eml/` holds the two equal. Content is as sent. Two interpretations, both
 * as mail clients make them: a Google Groups "'X' via Group" sender is replaced by the original sender
 * (`X-Original-From`, else `X-Original-Sender`), and a missing `Date` falls back to the first `Received` timestamp.
 */

interface ParseOptions {
    /** The host's id for the message. */
    id: string;
    /** `sentAt` when the message has neither `Date` nor `Received` (default: the epoch). */
    fallbackDate?: string;
}
declare function parseEml(raw: RawEmail, { id, fallbackDate }: ParseOptions): Promise<Message>;

export { type ParseOptions, parseEml };

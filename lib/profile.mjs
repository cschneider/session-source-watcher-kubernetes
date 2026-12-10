// SPDX-License-Identifier: Apache-2.0
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";

export class KubernetesError extends Error {
  constructor(kind, message, retryAfterS) {
    super(message);
    this.kind = kind;
    this.retryAfterS = retryAfterS;
  }
}

export function digest(value) {
  return createHash("sha256").update(value).digest("hex");
}

export async function readPrivateJson(path, limit) {
  // Open nonblocking so even an accidentally selected FIFO cannot hang a read.
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || (stat.mode & 0o077) !== 0 || stat.uid !== process.getuid() || stat.size > limit) {
      throw new Error("Expected a bounded owner-only regular file");
    }
    const buffer = Buffer.alloc(limit + 1);
    let length = 0;
    while (length < buffer.length) {
      const { bytesRead } = await file.read(buffer, length, buffer.length - length, null);
      if (!bytesRead) break;
      length += bytesRead;
    }
    if (length > limit) throw new Error("File exceeds size limit");
    return JSON.parse(buffer.toString("utf8", 0, length));
  } finally {
    await file.close();
  }
}

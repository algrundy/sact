import {
  assertObject,
  exactKeys,
  type ArchiveReceipt,
  ServiceFailure,
  sha256,
  text,
  token,
} from "../shared/common.ts";

// The stored `target-capture-v1` document, without its encoded body.
export type CaptureMetadata = {
  schema_version: 1;
  job_id: string;
  observed_at: string;
  status: number;
  final_url: string;
  content_type: string;
  body_sha256: string;
  archive?: ArchiveReceipt;
};

export type VerifiedPdf = {
  capture: CaptureMetadata;
  media_type: "application/pdf";
  bytes: Uint8Array;
};

export type DocumentLimits = {
  maximum_capture_bytes: number;
  maximum_document_bytes: number;
};

// Generic binary is accepted because many file servers label PDFs that way;
// a declared type that contradicts PDF is not.
const pdfContentTypes = ["application/pdf", "application/octet-stream"];

function rejected(code: string, message: string): ServiceFailure {
  return new ServiceFailure(422, code, false, message);
}

function decodedLength(encoded: string): number {
  const padding = encoded.endsWith("==") ? 2 : encoded.endsWith("=") ? 1 : 0;
  return encoded.length / 4 * 3 - padding;
}

function decodeBase64(encoded: string): Uint8Array {
  const binary = atob(encoded);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

function parseCapture(captureBytes: Uint8Array): {
  capture: CaptureMetadata;
  encoded: string;
} {
  try {
    const document = assertObject(
      JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(captureBytes)),
      "capture",
    );
    exactKeys(document, [
      "schema_version",
      "job_id",
      "observed_at",
      "status",
      "final_url",
      "content_type",
      "body_sha256",
      "body_base64",
      "archive",
    ], "capture");
    if (document.schema_version !== 1) throw new Error("capture schema");
    token(document.job_id, "job_id");
    const observed = text(document.observed_at, "observed_at");
    if (Number.isNaN(Date.parse(observed))) throw new Error("observed_at");
    if (
      !Number.isInteger(document.status) || (document.status as number) < 100 ||
      (document.status as number) > 599
    ) throw new Error("status");
    const finalUrl = new URL(text(document.final_url, "final_url"));
    if (finalUrl.protocol !== "https:" && finalUrl.protocol !== "http:") {
      throw new Error("final_url");
    }
    text(document.content_type, "content_type");
    if (!/^[a-f0-9]{64}$/.test(String(document.body_sha256))) {
      throw new Error("body_sha256");
    }
    const encoded = document.body_base64;
    if (
      typeof encoded !== "string" || encoded.length % 4 !== 0 ||
      !/^[A-Za-z0-9+/]*={0,2}$/.test(encoded)
    ) throw new Error("body_base64");
    const { body_base64: _, ...capture } = document;
    return { capture: capture as CaptureMetadata, encoded };
  } catch {
    throw rejected("invalid_capture", "capture document is invalid");
  }
}

function isPdf(bytes: Uint8Array): boolean {
  const head = new TextDecoder("latin1").decode(bytes.subarray(0, 8));
  if (!/^%PDF-\d\.\d$/.test(head)) return false;
  // Readers tolerate a trailer marker within the final kilobyte; its absence
  // means the transfer was truncated.
  const tail = new TextDecoder("latin1").decode(
    bytes.subarray(Math.max(0, bytes.length - 1024)),
  );
  return tail.includes("%%EOF");
}

// Verifies a stored HTTP capture and returns its exact body as a PDF, with
// the capture metadata preserved. Every check happens before bytes are
// returned; nothing is published here.
export async function captureToPdf(
  captureBytes: Uint8Array,
  limits: DocumentLimits,
): Promise<VerifiedPdf> {
  if (captureBytes.length > limits.maximum_capture_bytes) {
    throw new ServiceFailure(
      400,
      "result_too_large",
      false,
      "capture exceeds the document limit",
    );
  }
  const { capture, encoded } = parseCapture(captureBytes);
  // Partial (206) and empty (204) responses are not a complete document.
  if (capture.status !== 200) {
    throw rejected("capture_unsuccessful", "target did not return a document");
  }
  const declared = capture.content_type.split(";")[0].trim().toLowerCase();
  if (!pdfContentTypes.includes(declared)) {
    throw rejected("document_not_pdf", "capture is not declared as a PDF");
  }
  const length = decodedLength(encoded);
  if (length < 1 || length > limits.maximum_document_bytes) {
    throw new ServiceFailure(
      400,
      "result_too_large",
      false,
      "document exceeds the binding limit",
    );
  }
  const bytes = decodeBase64(encoded);
  if (
    bytes.length !== length || await sha256(bytes) !== capture.body_sha256
  ) {
    throw rejected("digest_mismatch", "capture body does not match its digest");
  }
  if (!isPdf(bytes)) {
    throw rejected("document_not_pdf", "capture body is not a PDF document");
  }
  return { capture, media_type: "application/pdf", bytes };
}

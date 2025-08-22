// Deno Deploy Edge Function for proxying requests to chat-gpt-oss.com

// --- 从环境变量中读取 SESSION_ID，这是更安全的方式 ---
const SESSION_ID = Deno.env.get("SESSION_ID");

// --- 检查 SESSION_ID 是否已设置 ---
if (!SESSION_ID) {
  // 如果没有设置，服务会提前报错，防止无效请求
  // 注意：在Deno Deploy的日志中，你会看到这个错误，提示你去设置环境变量
  console.error("SESSION_ID environment variable is not set!");
}

// 默认的浏览器指纹
const DEFAULT_FINGERPRINT = "a1b2c3d4e5f6g7h8i9j0";

/**
 * 将 chat-gpt-oss.com 返回的 SSE 流转换为 OpenAI 格式的 SSE 流
 */
function createOpenAIStreamTransformer(): TransformStream<Uint8Array, Uint8Array> {
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let contentBuffer = "";
  const messageId = crypto.randomUUID();

  return new TransformStream({
    transform(chunk, controller) {
      const text = decoder.decode(chunk, { stream: true });
      const lines = text.split('\n').filter(line => line.length > 0);

      for (const line of lines) {
        if (line.startsWith('data:')) {
          try {
            const dataContent = line.substring(5).trim();
            const data = JSON.parse(dataContent);

            if (data.content) {
              contentBuffer += data.content;
              const openAIChunk = {
                id: `chatcmpl-${messageId}`,
                object: "chat.completion.chunk",
                created: Math.floor(Date.now() / 1000),
                model: data.model_name || "gpt-oss-120b",
                choices: [{
                  index: 0,
                  delta: { content: data.content },
                  finish_reason: null,
                }],
              };
              controller.enqueue(encoder.encode(`data: ${JSON.stringify(openAIChunk)}\n\n`));
            }
          } catch (e) {
            // JSON 解析失败，忽略这一行
          }
        } else if (line.startsWith('event: summary')) {
            const finalChunk = {
                id: `chatcmpl-${messageId}`,
                object: "chat.completion.chunk",
                created: Math.floor(Date.now() / 1000),
                model: "gpt-oss-120b",
                choices: [{
                    index: 0,
                    delta: {},
                    finish_reason: "stop",
                }],
            };
            controller.enqueue(encoder.encode(`data: ${JSON.stringify(finalChunk)}\n\n`));
            controller.enqueue(encoder.encode('data: [DONE]\n\n'));
        }
      }
    },
  });
}

// Deno Deploy 的主服务函数
Deno.serve(async (req: Request) => {
  // 提前检查SESSION_ID，如果未设置则直接返回错误
  if (!SESSION_ID) {
    return new Response("Server configuration error: SESSION_ID is not set.", { status: 500 });
  }

  const url = new URL(req.url);
  const corsHeaders = {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Authorization, x-fingerprint',
  };
  if (req.method === 'OPTIONS') {
    return new Response(null, { headers: corsHeaders });
  }
  if (url.pathname === '/v1/chat/completions') {
    try {
      const clientJson = await req.json();
      const model = clientJson.model || 'gpt-oss-120b';
      const stream = clientJson.stream !== false; // 默认为流式
      const conversationText = clientJson.messages
        .map((msg: { role: string; content: string }) => `${msg.role}: ${msg.content}`)
        .join('\n');
      const headers = {
        'accept': 'text/event-stream', 'accept-language': 'zh-TW,zh;q=0.8',
        'content-type': 'application/json', 'cookie': `guest_session_id=${SESSION_ID}`,
        'origin': 'https://chat-gpt-oss.com', 'referer': 'https://chat-gpt-oss.com/',
        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36',
        'x-fingerprint': req.headers.get('x-fingerprint') || DEFAULT_FINGERPRINT,
      };
      const payload = {
        "conversation_id": null, "model": model, "content": conversationText,
        "reasoning_effort": clientJson.reasoning_effort || "low", "verbosity": clientJson.verbosity || "low"
      };
      const apiResponse = await fetch('https://chat-gpt-oss.com/api/message', {
        method: 'POST', headers: headers, body: JSON.stringify(payload),
      });
      if (!apiResponse.ok) throw new Error(`API error: ${apiResponse.statusText}`);
      if (stream) {
        const transformedStream = apiResponse.body!.pipeThrough(createOpenAIStreamTransformer());
        return new Response(transformedStream, { headers: { ...corsHeaders, 'Content-Type': 'text/event-stream; charset=utf-8' } });
      } else {
        return new Response("Non-streaming is not implemented in this proxy.", { status: 400 });
      }
    } catch (error) {
      return new Response(error.message, { status: 500 });
    }
  }
  if (url.pathname === '/v1/models') {
    const modelsData = {
      object: "list",
      data: [
        { id: "gpt-oss-120b", object: "model", created: Date.now(), owned_by: "chat-gpt-oss" },
        { id: "gpt-5-nano", object: "model", created: Date.now(), owned_by: "chat-gpt-oss" },
      ],
    };
    return new Response(JSON.stringify(modelsData), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
  }
  return new Response("2API Proxy for chat-gpt-oss.com is running.", { headers: corsHeaders });
});

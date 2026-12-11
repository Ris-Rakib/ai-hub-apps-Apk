geniex_chat_android/src/main/java/com/geniex/demo/LocalOpenAIServer.kt
package com.geniex.demo

import com.geniex.sdk.LlmWrapper
import com.geniex.sdk.bean.ChatMessage
import com.geniex.sdk.bean.LlmStreamResult
import fi.iki.elonen.NanoHTTPD
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.runBlocking
import org.json.JSONArray
import org.json.JSONObject
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.nio.charset.StandardCharsets

class LocalOpenAIServer(
    port: Int = 8080,
    private val getLlm: () -> LlmWrapper?,
    private val getModelName: () -> String,
) : NanoHTTPD("127.0.0.1", port) {

    override fun serve(session: IHTTPSession): Response {
        if (session.method == Method.OPTIONS) {
            return addCors(newFixedLengthResponse(Response.Status.OK, "text/plain", ""))
        }

        val uri = session.uri.trimEnd('/')
        if (session.method == Method.GET && uri == "/v1/models") {
            val body = JSONObject().apply {
                put("object", "list")
                put("data", JSONArray().put(JSONObject().apply {
                    put("id", getModelName())
                    put("object", "model")
                    put("owned_by", "geniex-npu")
                }))
            }
            return addCors(newFixedLengthResponse(Response.Status.OK, "application/json", body.toString()))
        }

        if (session.method == Method.POST && uri == "/v1/chat/completions") {
            val llm = getLlm()
                ?: return addCors(newFixedLengthResponse(Response.Status.SERVICE_UNAVAILABLE, "application/json", """{"error":"Load a model in GenieX first"}"""))

            val files = HashMap<String, String>()
            session.parseBody(files)
            val req = JSONObject(files["postData"] ?: "{}")
            val stream = req.optBoolean("stream", false)
            val msgsJson = req.optJSONArray("messages") ?: JSONArray()

            val chatMsgs = Array(msgsJson.length()) { i ->
                val m = msgsJson.getJSONObject(i)
                ChatMessage(role = m.optString("role", "user"), content = m.optString("content", ""))
            }

            val prompt = runBlocking {
                llm.applyChatTemplate(chatMsgs, null, false).getOrNull()?.formattedText
            } ?: chatMsgs.joinToString("\n") { "${it.role}: ${it.content}" }

            val config = GenerationConfigSample().toGenerationConfig().copy(
                maxNewTokens = req.optInt("max_tokens", 1024),
                temperature = req.optDouble("temperature", 0.7).toFloat(),
            )

            return if (stream) {
                streamSseResponse(llm, prompt, config)
            } else {
                blockingJsonResponse(llm, prompt, config)
            }
        }

        return addCors(newFixedLengthResponse(Response.Status.NOT_FOUND, "application/json", """{"error":"Not found"}"""))
    }

    private fun blockingJsonResponse(llm: LlmWrapper, prompt: String, config: com.geniex.sdk.bean.GenerationConfig): Response {
        val sb = StringBuilder()
        runBlocking {
            llm.generateStreamFlow(prompt, config).collect { res ->
                if (res is LlmStreamResult.Token) sb.append(res.text)
            }
        }
        val resp = JSONObject().apply {
            put("id", "chatcmpl-${System.currentTimeMillis()}")
            put("object", "chat.completion")
            put("created", System.currentTimeMillis() / 1000)
            put("model", getModelName())
            put("choices", JSONArray().put(JSONObject().apply {
                put("index", 0)
                put("message", JSONObject().apply {
                    put("role", "assistant")
                    put("content", sb.toString())
                })
                put("finish_reason", "stop")
            }))
        }
        return addCors(newFixedLengthResponse(Response.Status.OK, "application/json", resp.toString()))
    }

    private fun streamSseResponse(llm: LlmWrapper, prompt: String, config: com.geniex.sdk.bean.GenerationConfig): Response {
        val pipeIn = PipedInputStream(16384)
        val pipeOut = PipedOutputStream(pipeIn)
        val id = "chatcmpl-${System.currentTimeMillis()}"
        val model = getModelName()

        Thread {
            try {
                runBlocking {
                    llm.generateStreamFlow(prompt, config).collect { res ->
                        if (res is LlmStreamResult.Token) {
                            val chunk = JSONObject().apply {
                                put("id", id)
                                put("object", "chat.completion.chunk")
                                put("created", System.currentTimeMillis() / 1000)
                                put("model", model)
                                put("choices", JSONArray().put(JSONObject().apply {
                                    put("index", 0)
                                    put("delta", JSONObject().put("content", res.text))
                                    put("finish_reason", JSONObject.NULL)
                                }))
                            }
                            pipeOut.write("data: $chunk\n\n".toByteArray(StandardCharsets.UTF_8))
                            pipeOut.flush()
                        }
                    }
                }
                val doneChunk = JSONObject().apply {
                    put("id", id)
                    put("object", "chat.completion.chunk")
                    put("created", System.currentTimeMillis() / 1000)
                    put("model", model)
                    put("choices", JSONArray().put(JSONObject().apply {
                        put("index", 0)
                        put("delta", JSONObject())
                        put("finish_reason", "stop")
                    }))
                }
                pipeOut.write("data: $doneChunk\n\ndata: [DONE]\n\n".toByteArray(StandardCharsets.UTF_8))
                pipeOut.flush()
            } catch (_: Exception) {
            } finally {
                runCatching { pipeOut.close() }
            }
        }.start()

        return addCors(newChunkedResponse(Response.Status.OK, "text/event-stream", pipeIn))
    }

    private fun addCors(r: Response): Response {
        r.addHeader("Access-Control-Allow-Origin", "*")
        r.addHeader("Access-Control-Allow-Headers", "Content-Type, Authorization")
        r.addHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        return r
    }
}

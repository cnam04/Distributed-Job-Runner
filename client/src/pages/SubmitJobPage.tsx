import { useRef, useState, type FormEvent } from 'react'
import SiteHeader from '../components/SiteHeader.tsx'

const dockerfilePrompt = `Help me prepare this project to run on a distributed CSV job runner. Inspect the project and create a file named Dockerfile in the repository root.

The Dockerfile should install the dependencies and configure the container to run the project's CSV processing program automatically. Use the existing project structure and explain any changes needed.

The program must:
- Read a CSV chunk from the path in JOB_INPUT_PATH (/data/input.csv).
- Write its result as a CSV to the path in JOB_OUTPUT_PATH (/data/output.csv).
- Process each chunk independently without relying on shared storage or task completion order.
- Write a nonempty, consistent CSV header across all chunks, even when a chunk has no output rows.
- Exit with code 0 on success and a nonzero code on failure.

If the existing program does not meet these requirements, update it or explain the necessary changes. Show me how to build and test the image locally. Ask for any project details you need rather than guessing.`

export default function SubmitJobPage() {
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const [uploadPercent, setUploadPercent] = useState<number | null>(0)
  const [copyStatus, setCopyStatus] = useState('')
  const dialogRef = useRef<HTMLDialogElement>(null)

  async function copyPrompt() {
    try {
      await navigator.clipboard.writeText(dockerfilePrompt)
      setCopyStatus('Prompt copied.')
    } catch {
      setCopyStatus('Could not copy automatically. Select the prompt and copy it manually.')
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (submitting) return
    setError('')

    const fields = event.currentTarget.elements
    const rowsPerChunk = (fields.namedItem('rowsPerChunk') as HTMLInputElement).valueAsNumber
    const dataset = (fields.namedItem('dataset') as HTMLInputElement).files?.[0]
    if (!Number.isSafeInteger(rowsPerChunk) || rowsPerChunk < 1) {
      setError('Rows per chunk must be a positive whole number within the safe integer range.')
      return
    }
    if (!dataset) {
      setError('Choose a CSV dataset to upload.')
      return
    }

    // The streaming endpoint needs all metadata before the dataset part.
    const data = new FormData()
    data.append('repoUrl', (fields.namedItem('repoUrl') as HTMLInputElement).value.trim())
    data.append('dockerfilePath', (fields.namedItem('dockerfilePath') as HTMLInputElement).value.trim())
    data.append('rowsPerChunk', String(rowsPerChunk))
    data.append('dataset', dataset)

    setUploadPercent(0)
    setSubmitting(true)
    try {
      const response = await new Promise<XMLHttpRequest>((resolve, reject) => {
        const request = new XMLHttpRequest()
        request.open('POST', '/api/jobs')
        request.upload.onprogress = ({ lengthComputable, loaded, total }) => {
          setUploadPercent(lengthComputable && total > 0 ? Math.min(100, Math.floor(loaded / total * 100)) : null)
        }
        request.upload.onload = () => setUploadPercent(100)
        request.onload = () => resolve(request)
        request.onerror = () => reject(new Error('The upload connection failed. Check your network connection and try again.'))
        request.onabort = () => reject(new Error('The upload was cancelled. Select your dataset and try again.'))
        request.send(data)
      })
      let result: { id?: unknown; error?: unknown } | null
      try {
        result = JSON.parse(response.responseText) as typeof result
      } catch {
        result = { error: response.responseText.trim() }
      }
      if (response.status < 200 || response.status >= 300) {
        const message = typeof result?.error === 'string' ? result.error : ''
        throw new Error(message || (response.status === 413
          ? 'The upload exceeds this server\'s configured size limit. Use a smaller CSV or contact the server administrator.'
          : `Could not submit job (HTTP ${response.status}). Please try again.`))
      }
      if (typeof result?.id !== 'string' || !result.id) {
        throw new Error('The server returned no job ID. Check with the server administrator before submitting again.')
      }
      window.location.assign(`/jobs/${encodeURIComponent(result.id)}`)
    } catch (error) {
      setError(error instanceof Error ? error.message : 'Could not submit job')
      setSubmitting(false)
    }
  }

  return (
    <div className="app-shell">
      <SiteHeader current="submit" />

      <main className="container is-max-desktop page-content">
        <div className="columns is-variable is-8 is-4-mobile">
          <section className="column is-5 intro-panel">
            <p className="eyebrow">SUNY New Paltz / CS</p>
            <h1 className="title is-1">Run the work.<br />Not your laptop.</h1>
            <p className="intro-copy">
              Send a containerized workload to shared campus servers and follow it from build to completion.
            </p>

            <div className="process-list" aria-label="Job process">
              <div><span>01</span><p><strong>Submit</strong>Your repository, Dockerfile, and CSV</p></div>
              <div><span>02</span><p><strong>Run</strong>CSV chunks across shared workers</p></div>
              <div><span>03</span><p><strong>Download</strong>The merged CSV when complete</p></div>
            </div>
          </section>

          <section className="column is-7">
            <form className="box job-form" onSubmit={submit}>
              <div className="form-heading">
                <div>
                  <p className="eyebrow">New workload</p>
                  <h2 className="title is-3">Submit a job</h2>
                </div>
                <span className="draft-badge">CSV pipeline</span>
              </div>

              <div className="field">
                <label className="label" htmlFor="repoUrl">GitHub repository</label>
                <div className="control command-control">
                  <input
                    className="input"
                    id="repoUrl"
                    name="repoUrl"
                    type="url"
                    defaultValue="https://github.com/cnam04/test_repo"
                    aria-describedby="repository-help"
                    disabled={submitting}
                    required
                  />
                </div>
                <p className="help" id="repository-help">The repository must include everything needed to build the job.</p>
              </div>

              <div className="field">
                <label className="label" htmlFor="dockerfilePath">Dockerfile path</label>
                <div className="control path-control">
                  <span aria-hidden="true">repo /</span>
                  <input
                    className="input"
                    id="dockerfilePath"
                    name="dockerfilePath"
                    type="text"
                    defaultValue="Dockerfile"
                    aria-describedby="dockerfile-help"
                    disabled={submitting}
                    required
                  />
                </div>
                <p className="help" id="dockerfile-help">Need a Dockerfile? Get an <button className="help-link" type="button" disabled={submitting} onClick={() => { setCopyStatus(''); dialogRef.current?.showModal() }}>AI prompt</button> to generate one in seconds!</p>
              </div>

              <div className="field">
                <label className="label" htmlFor="rowsPerChunk">Rows per chunk</label>
                <div className="control">
                  <input
                    className="input"
                    id="rowsPerChunk"
                    name="rowsPerChunk"
                    type="number"
                    min="1"
                    step="1"
                    defaultValue={250000}
                    aria-describedby="chunk-help"
                    disabled={submitting}
                    required
                  />
                </div>
                <p className="help" id="chunk-help">Each task processes up to this many CSV data rows.</p>
              </div>

              <div className="field">
                <label className="label" htmlFor="dataset">CSV dataset</label>
                <div className="control">
                  <input
                    className="input"
                    id="dataset"
                    name="dataset"
                    type="file"
                    accept=".csv,text/csv"
                    aria-describedby="dataset-help"
                    disabled={submitting}
                    required
                  />
                </div>
                <p className="help" id="dataset-help">Upload limit: 20 GiB by default, configurable by the server administrator. The server validates your CSV.</p>
              </div>

              {error && <p className="help is-danger mb-4" role="alert">{error}</p>}

              {submitting && (
                <div className="mb-4">
                  <p className="help mb-2" id="upload-status" role="status">
                    {uploadPercent === 100
                      ? 'Upload 100% complete. Validating dataset on the server...'
                      : `Uploading dataset${uploadPercent === null ? '...' : `: ${uploadPercent}%`}`}
                  </p>
                  <progress className="progress is-warning" max={100} value={uploadPercent ?? undefined} aria-labelledby="upload-status">
                    {uploadPercent === null ? 'Uploading' : `${uploadPercent}%`}
                  </progress>
                </div>
              )}

              <button className={`button submit-button is-fullwidth${submitting ? ' is-loading' : ''}`} type="submit" disabled={submitting} aria-busy={submitting}>
                Submit job <span aria-hidden="true">-&gt;</span>
              </button>
            </form>
          </section>
        </div>
      </main>

      <dialog className="dockerfile-dialog" ref={dialogRef} aria-labelledby="dockerfile-dialog-title" onKeyDown={(event) => { if (event.key === 'Escape') { event.preventDefault(); dialogRef.current?.close() } }}>
        <div className="dockerfile-dialog-heading">
          <div>
            <p className="eyebrow">Job preparation</p>
            <h2 className="title is-4" id="dockerfile-dialog-title">Create a Dockerfile</h2>
          </div>
          <button className="dialog-close" type="button" aria-label="Close" title="Close" onClick={() => dialogRef.current?.close()}>&times;</button>
        </div>
        <p>A Dockerfile is a set of instructions for building a container image. It describes the environment, dependencies, and command needed to run your project. The job runner builds that image from your repository and runs it on its workers.</p>
        <p className="dockerfile-prompt-label">Prompt for your AI assistant</p>
        <textarea className="dockerfile-prompt" aria-label="Dockerfile generation prompt" readOnly value={dockerfilePrompt} onFocus={(event) => event.currentTarget.select()} />
        <div className="dockerfile-dialog-actions">
          <button className="button submit-button" type="button" onClick={() => void copyPrompt()}>Copy prompt</button>
          <span role="status">{copyStatus}</span>
        </div>
        <p className="dockerfile-dialog-note">Share your project files or open your AI assistant in the project so it can inspect them. Review the generated changes and commit the Dockerfile to your repository before submitting.</p>
      </dialog>
    </div>
  )
}

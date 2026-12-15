/*
© 2025 Sharon Aicler (saichler@gmail.com)

Layer 8 Ecosystem is licensed under the Apache License, Version 2.0.
You may obtain a copy of the License at:

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package csvexport

import (
	"fmt"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
	"github.com/saichler/l8types/go/types/l8api"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const exportPageSize = 500

var (
	limitClauseRe = regexp.MustCompile(`(?i)\s+limit\s+(\d+)`)
	pageClauseRe  = regexp.MustCompile(`(?i)\s+page\s+\d+`)
)

func (this *CsvExport) Post(elems ifs.IElements, vnic ifs.IVNic) ifs.IElements {
	req, ok := elems.Element().(*l8api.L8CsvExportRequest)
	if !ok {
		return object.NewError("invalid csv export request type")
	}

	// Without a query: every record of ModelType (the original behavior).
	baseText := "select * from " + req.ModelType
	aaaId := ""
	maxRows := 0
	var queryColumns []string
	modelType := req.ModelType

	// With a query: its filter, its columns, its limit, and its user.
	if req.Query != nil && strings.TrimSpace(req.Query.Text) != "" {
		// The limit is read from the text, then the query is parsed without its
		// limit and page (the parser caps a limit at 1000; the export pages by itself).
		if lm := limitClauseRe.FindStringSubmatch(req.Query.Text); lm != nil {
			if n, err := strconv.Atoi(lm[1]); err == nil && n > 0 {
				maxRows = n
			}
		}
		baseText = strings.TrimSpace(pageClauseRe.ReplaceAllString(limitClauseRe.ReplaceAllString(req.Query.Text, ""), ""))
		aaaId = req.Query.AaaId
		parsed, err := object.NewFromQuery(&l8api.L8Query{Text: baseText, AaaId: aaaId}, vnic.Resources())
		if err != nil {
			return object.NewError("query error: " + err.Error())
		}
		pe, ok := parsed.(*object.Elements)
		if !ok || pe.PQuery() == nil {
			return object.NewError("query error: cannot parse " + baseText)
		}
		pq := pe.PQuery()
		if modelType == "" {
			modelType = pq.RootType
		}
		queryColumns = pq.Properties
	}

	info, err := vnic.Resources().Registry().Info(modelType)
	if err != nil {
		return object.NewError("unknown model type: " + modelType)
	}

	columns := selectColumns(info.Type(), queryColumns)
	if len(columns) == 0 {
		return object.NewError("no exportable attributes for: " + modelType)
	}
	headers := make([]string, len(columns))
	for i, col := range columns {
		headers[i] = col.Path
	}

	handler, hasLocal := vnic.Resources().Services().ServiceHandler(req.ServiceName, byte(req.ServiceArea))

	page := 0
	var rows [][]string

	for {
		text := fmt.Sprintf("%s limit %d page %d", baseText, exportPageSize, page)

		var resp ifs.IElements
		if hasLocal {
			queryElems, err := object.NewFromQuery(&l8api.L8Query{Text: text, AaaId: aaaId}, vnic.Resources())
			if err != nil {
				return object.NewError("query error: " + err.Error())
			}
			resp = handler.Get(queryElems, vnic)
		} else if aaaId != "" {
			resp = vnic.Request("", req.ServiceName, byte(req.ServiceArea), ifs.GET, text, 30, aaaId)
		} else {
			resp = vnic.Request("", req.ServiceName, byte(req.ServiceArea), ifs.GET, text, 30)
		}

		if resp.Error() != nil {
			return object.NewError("fetch error: " + resp.Error().Error())
		}

		items := resp.Elements()
		if len(items) == 0 {
			break
		}

		for _, item := range items {
			if maxRows > 0 && len(rows) == maxRows {
				break
			}
			rows = append(rows, extractRow(item, columns))
		}

		if len(items) < exportPageSize || (maxRows > 0 && len(rows) == maxRows) {
			break
		}
		page++
	}

	csvData := buildCSV(headers, rows)
	filename := fmt.Sprintf("%s_%s.csv", modelType, time.Now().Format("2006-01-02"))

	resp := &l8api.L8CsvExportResponse{
		CsvData:  csvData,
		Filename: filename,
		RowCount: int32(len(rows)),
	}
	return object.New(nil, resp)
}
